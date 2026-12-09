"""Tests for the explicitly opt-in HTTP/1.0 persistent-connection mode.

The historical h11 behavior is that any HTTP/1.0 peer forces the connection
into :data:`h11.MUST_CLOSE` after the first cycle and h11 refuses to emit
HTTP/1.0 status/request lines. ``Connection(..., allow_http10_keep_alive=True)``
adds an explicit mode in which an HTTP/1.0 connection can run multiple
request/response cycles via :meth:`h11.Connection.start_next_cycle`, but
only when both sides explicitly agree with ``Connection: keep-alive`` and
both messages have a definite self-delimiting length.

These tests pin down the requirements:

* the fixed ``GET /one HTTP/1.0`` + ``Connection: keep-alive`` scenario with a
  length-0 HTTP/1.0 response enters MUST_CLOSE by default and reuses the
  connection (``GET /two``) once the mode is enabled;
* lengthless EOF-framed responses and byte-at-a-time delivery are handled;
* ``Connection: close`` on either side, truncated bodies and protocol
  switches can never be reused;
* bytes belonging to a previous body never swallow the next buffered
  request;
* ordinary HTTP/1.1 semantics and the default HTTP/1.0 behavior are
  unchanged.
"""

from typing import cast, Dict, List, Optional, Tuple

import pytest

from .._connection import _keep_alive, Connection, NEED_DATA, PAUSED
from .._events import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Event,
    InformationalResponse,
    Request,
    Response,
)
from .._state import (
    CLIENT,
    CLOSED,
    DONE,
    ERROR,
    IDLE,
    MUST_CLOSE,
    SEND_RESPONSE,
    SERVER,
    SWITCHED_PROTOCOL,
)
from .._util import LocalProtocolError, RemoteProtocolError
from .helpers import get_all_events

ONE_REQUEST = b"GET /one HTTP/1.0\r\n" b"Connection: keep-alive\r\n" b"\r\n"
TWO_REQUEST = b"GET /two HTTP/1.0\r\n" b"Connection: keep-alive\r\n" b"\r\n"


def pump(conn: Connection) -> List[Event]:
    """Drain ``next_event`` until NEED_DATA/PAUSED/ConnectionClosed."""
    events: List[Event] = []
    while True:
        event = conn.next_event()
        if event in (NEED_DATA, PAUSED):
            break
        event = cast(Event, event)
        events.append(event)
        if type(event) is ConnectionClosed:
            break
    return events


def feed_byte_by_byte(conn: Connection, data: bytes) -> List[Event]:
    """Feed *data* one byte at a time, pumping after every byte."""
    events: List[Event] = []
    for i in range(len(data)):
        conn.receive_data(data[i : i + 1])
        while True:
            event = conn.next_event()
            if event in (NEED_DATA, PAUSED):
                break
            event = cast(Event, event)
            events.append(event)
            if type(event) is ConnectionClosed:
                return events
    return events


def send_zero_length_10_response(
    server: Connection, extra_headers: Optional[List[Tuple[str, str]]] = None
) -> bytes:
    """Send the fixed length-0 HTTP/1.0 response plus its EndOfMessage."""
    headers: List[Tuple[str, str]] = [("Content-Length", "0")]
    if extra_headers:
        headers = extra_headers + headers
    wire = server.send(Response(status_code=200, headers=headers, http_version="1.0"))
    wire += server.send(EndOfMessage())
    return wire


# ---------------------------------------------------------------------------
# Default behavior stays exactly as before
# ---------------------------------------------------------------------------


def test_default_mode_fixed_scenario_enters_must_close() -> None:
    # Requirement 3, first half: without the opt-in flag the fixed
    # GET /one HTTP/1.0 + Connection: keep-alive exchange still goes
    # straight to MUST_CLOSE, despite the explicit keep-alive token and the
    # definite length of the (implicitly empty) request.
    c = Connection(SERVER)
    c.receive_data(ONE_REQUEST)
    events = pump(c)

    assert events == [
        Request(
            method="GET",
            target="/one",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]
    assert c.their_state is MUST_CLOSE
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: SEND_RESPONSE}

    # h11 still refuses to emit a legal HTTP/1.0 response line by default.
    with pytest.raises(LocalProtocolError, match="I only send HTTP/1.1"):
        c.send(
            Response(
                status_code=200,
                headers=[("Content-Length", "0")],
                http_version="1.0",
            )
        )
    # The failed send leaves our (server) state in ERROR, as usual.
    assert c.our_state is ERROR


def test_keep_alive_helper_keeps_old_one_argument_semantics() -> None:
    # The module-level helper remains callable with its original signature.
    assert not _keep_alive(
        Request(method="GET", target="/", headers=[], http_version="1.0")
    )
    assert not _keep_alive(Response(status_code=200, headers=[], http_version="1.0"))
    assert _keep_alive(Request(method="GET", target="/", headers=[("Host", "a")]))
    assert not _keep_alive(
        Request(
            method="GET",
            target="/",
            headers=[("Host", "a"), ("Connection", "close")],
        )
    )
    # With the opt-in flag on, close still wins over every other token.
    assert not _keep_alive(
        Request(
            method="GET",
            target="/",
            headers=[("Connection", "keep-alive, close")],
            http_version="1.0",
        ),
        allow_http10_keep_alive=True,
    )
    # Explicit keep-alive plus definite framing enables the 1.0 case...
    assert _keep_alive(
        Request(
            method="GET",
            target="/",
            headers=[("Connection", "keep-alive")],
            http_version="1.0",
        ),
        allow_http10_keep_alive=True,
        request_method=b"GET",
    )
    # ...but a lengthless EOF-framed 1.0 response does not qualify.
    assert not _keep_alive(
        Response(
            status_code=200,
            headers=[("Connection", "keep-alive")],
            http_version="1.0",
        ),
        allow_http10_keep_alive=True,
        request_method=b"GET",
    )
    # ...and a 1.0 message without the explicit token still defaults to close.
    assert not _keep_alive(
        Request(method="GET", target="/", headers=[], http_version="1.0"),
        allow_http10_keep_alive=True,
        request_method=b"GET",
    )


def test_constructor_rejects_bad_role_with_or_without_flag() -> None:
    with pytest.raises(ValueError):
        Connection("CLIENT", allow_http10_keep_alive=True)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# The opt-in mode: requirement 3's fixed scenario
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"allow_http10_keep_alive": True},
        {"http10_keep_alive": True},
        {"http10_keepalive": True},
        {"enable_http10_keep_alive": True},
        {"keep_alive_http10": True},
        {"allow_http_1_0_keep_alive": True},
    ],
)
def test_fixed_scenario_reuses_for_get_two(kwargs: Dict[str, bool]) -> None:
    c = Connection(SERVER, **kwargs)

    c.receive_data(ONE_REQUEST)
    assert pump(c) == [
        Request(
            method="GET",
            target="/one",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]
    # The request side negotiated keep-alive: no automatic MUST_CLOSE.
    assert c.their_state is DONE
    assert c.states == {CLIENT: DONE, SERVER: SEND_RESPONSE}

    # A legal length-0 HTTP/1.0 response is emitted verbatim as 1.0; h11
    # makes the server's explicit keep-alive agreement visible on the wire.
    wire = send_zero_length_10_response(c)
    assert wire == (
        b"HTTP/1.0 200 \r\n"
        b"Content-Length: 0\r\n"
        b"Connection: keep-alive\r\n"
        b"\r\n"
    )
    assert c.states == {CLIENT: DONE, SERVER: DONE}

    c.start_next_cycle()
    assert c.states == {CLIENT: IDLE, SERVER: IDLE}

    # Requirement 3, second half: GET /two parses on the same connection.
    c.receive_data(TWO_REQUEST)
    events = pump(c)
    assert events == [
        Request(
            method="GET",
            target="/two",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]
    assert c.their_state is DONE

    # And a second response/cycle keeps working.
    assert send_zero_length_10_response(c) == (
        b"HTTP/1.0 200 \r\n"
        b"Content-Length: 0\r\n"
        b"Connection: keep-alive\r\n"
        b"\r\n"
    )
    c.start_next_cycle()
    assert c.states == {CLIENT: IDLE, SERVER: IDLE}


def test_explicit_response_keep_alive_header_is_not_rewritten() -> None:
    # If the application already wrote Connection: keep-alive, h11 preserves
    # the header list order and casing-independent content exactly.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump(c)
    wire = send_zero_length_10_response(c, extra_headers=[("Connection", "Keep-Alive")])
    assert wire == (
        b"HTTP/1.0 200 \r\n"
        b"Connection: Keep-Alive\r\n"
        b"Content-Length: 0\r\n"
        b"\r\n"
    )
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()
    c.receive_data(TWO_REQUEST)
    assert cast(Request, pump(c)[0]).target == b"/two"


def test_mixed_case_and_comma_list_keep_alive_tokens() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"GET /one HTTP/1.0\r\n" b"Connection: Keep-Alive, X-Custom\r\n" b"\r\n"
    )
    pump(c)
    assert c.their_state is DONE
    wire = send_zero_length_10_response(c)
    assert b"Connection: keep-alive\r\n" in wire
    c.start_next_cycle()
    c.receive_data(TWO_REQUEST)
    assert cast(Request, pump(c)[0]).target == b"/two"


def test_two_cycles_with_definite_request_and_response_bodies() -> None:
    # A POST with a declared request body and a response with a declared
    # body both cycle cleanly; body bytes are not mistaken for the next
    # request.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    first = (
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 5\r\n"
        b"\r\n"
        b"hello"
    )
    c.receive_data(first)
    assert pump(c) == [
        Request(
            method="POST",
            target="/one",
            headers=[
                ("connection", "keep-alive"),
                ("content-length", "5"),
            ],
            http_version="1.0",
        ),
        Data(data=b"hello"),
        EndOfMessage(),
    ]

    wire = c.send(
        Response(
            status_code=200,
            headers=[("Content-Length", "5")],
            http_version="1.0",
        )
    )
    wire += c.send(Data(data=b"world"))
    wire += c.send(EndOfMessage())
    assert wire == (
        b"HTTP/1.0 200 \r\n"
        b"Content-Length: 5\r\n"
        b"Connection: keep-alive\r\n"
        b"\r\n"
        b"world"
    )
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()

    c.receive_data(TWO_REQUEST)
    events = pump(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/two"


# ---------------------------------------------------------------------------
# Pipelined bytes already sitting in the receive buffer
# ---------------------------------------------------------------------------


def test_next_request_in_same_buffer_is_not_swallowed() -> None:
    # Both bodyless requests arrive in a single receive_data() call.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST + TWO_REQUEST)

    events = pump(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/one"
    # Client role is DONE while data remains buffered -> PAUSED, and the
    # buffered tail is exactly the second request.
    assert c.next_event() is PAUSED
    assert bytes(c.trailing_data[0]) == TWO_REQUEST

    send_zero_length_10_response(c)
    c.start_next_cycle()

    events = pump(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/two"
    assert bytes(c.trailing_data[0]) == b""


def test_pipelined_request_after_nonzero_length_body() -> None:
    # The ContentLengthReader must consume exactly the declared body bytes,
    # leaving the concatenated next request intact.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    stream = (
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 5\r\n"
        b"\r\n"
        b"hello" + TWO_REQUEST
    )
    c.receive_data(stream)
    events = pump(c)
    assert [type(e) for e in events] == [Request, Data, EndOfMessage]
    assert cast(Data, events[1]).data == b"hello"
    assert c.next_event() is PAUSED
    assert bytes(c.trailing_data[0]) == TWO_REQUEST

    send_zero_length_10_response(c)
    c.start_next_cycle()
    assert cast(Request, pump(c)[0]).target == b"/two"


# ---------------------------------------------------------------------------
# Byte-by-byte input (requirement 3's "逐字节输入")
# ---------------------------------------------------------------------------


def test_byte_by_byte_server_two_cycles() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    assert feed_byte_by_byte(c, ONE_REQUEST) == [
        Request(
            method="GET",
            target="/one",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]
    assert c.their_state is DONE

    send_zero_length_10_response(c)
    c.start_next_cycle()

    assert feed_byte_by_byte(c, TWO_REQUEST) == [
        Request(
            method="GET",
            target="/two",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]


def test_byte_by_byte_lengthless_response_still_closes() -> None:
    # Byte-at-a-time delivery of a lengthless (EOF-framed) 1.0 response must
    # end in MUST_CLOSE/CLOSED; reuse is impossible.
    c = Connection(CLIENT, allow_http10_keep_alive=True)
    c.send(
        Request(
            method="GET",
            target="/one",
            headers=[("Connection", "keep-alive")],
            http_version="1.0",
        )
    )
    c.send(EndOfMessage())

    response_bytes = b"HTTP/1.0 200 OK\r\n" b"Connection: keep-alive\r\n" b"\r\n" b"abc"
    events = feed_byte_by_byte(c, response_bytes)
    assert type(events[0]) is Response
    assert b"".join(e.data for e in events if type(e) is Data) == b"abc"
    # No Content-Length -> EOF framing -> keep-alive is off immediately.
    assert c.our_state is MUST_CLOSE

    c.receive_data(b"")
    assert [type(e) for e in pump(c)] == [EndOfMessage, ConnectionClosed]
    assert c.their_state is CLOSED
    with pytest.raises(LocalProtocolError, match="not in a reusable state"):
        c.start_next_cycle()


# ---------------------------------------------------------------------------
# Non-reusable cases from requirement 2
# ---------------------------------------------------------------------------


def test_lengthless_eof_response_cannot_reuse_client_side() -> None:
    c = Connection(CLIENT, allow_http10_keep_alive=True)
    c.send(
        Request(
            method="GET",
            target="/one",
            headers=[("Connection", "keep-alive")],
            http_version="1.0",
        )
    )
    c.send(EndOfMessage())

    c.receive_data(
        b"HTTP/1.0 200 OK\r\n" b"Connection: keep-alive\r\n" b"\r\n" b"12345"
    )
    events = pump(c)
    assert [type(e) for e in events[:2]] == [Response, Data]
    assert c.our_state is MUST_CLOSE

    c.receive_data(b"")
    assert [type(e) for e in pump(c)] == [EndOfMessage, ConnectionClosed]
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: CLOSED}
    with pytest.raises(LocalProtocolError, match="not in a reusable state"):
        c.start_next_cycle()


def test_server_sending_lengthless_response_forces_close() -> None:
    # Server responds to a keep-alive 1.0 request with a body but no
    # Content-Length: EOF framing is selected and h11 emits Connection: close.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump(c)

    wire = c.send(Response(status_code=200, headers=[], http_version="1.0"))
    assert wire == b"HTTP/1.0 200 \r\nConnection: close\r\n\r\n"
    assert c.send(Data(data=b"body")) == b"body"
    c.send(EndOfMessage())
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


def test_http10_request_without_explicit_token_closes_even_when_enabled() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(b"GET /one HTTP/1.0\r\n\r\n")
    assert pump(c) == [
        Request(method="GET", target="/one", headers=[], http_version="1.0"),
        EndOfMessage(),
    ]
    assert c.their_state is MUST_CLOSE

    wire = send_zero_length_10_response(c)
    assert wire == (
        b"HTTP/1.0 200 \r\n" b"Content-Length: 0\r\n" b"Connection: close\r\n" b"\r\n"
    )
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


@pytest.mark.parametrize(
    "request_bytes",
    [
        b"GET /one HTTP/1.0\r\nConnection: close\r\n\r\n",
        b"GET /one HTTP/1.0\r\nConnection: keep-alive, close\r\n\r\n",
        b"GET /one HTTP/1.0\r\nConnection: CLOSE\r\n\r\n",
    ],
)
def test_request_close_forces_close(request_bytes: bytes) -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(request_bytes)
    assert type(pump(c)[0]) is Request
    assert c.their_state is MUST_CLOSE

    wire = send_zero_length_10_response(c)
    assert b"Connection: close\r\n" in wire
    assert b"keep-alive" not in wire.split(b"\r\n\r\n")[0].lower()
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


def test_response_explicit_close_forces_close() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump(c)
    wire = c.send(
        Response(
            status_code=200,
            headers=[("Content-Length", "0"), ("Connection", "close")],
            http_version="1.0",
        )
    )
    assert b"Connection: close\r\n" in wire
    c.send(EndOfMessage())
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


def test_truncated_response_is_protocol_error_and_not_reusable() -> None:
    c = Connection(CLIENT, allow_http10_keep_alive=True)
    c.send(
        Request(
            method="GET",
            target="/one",
            headers=[("Connection", "keep-alive")],
            http_version="1.0",
        )
    )
    c.send(EndOfMessage())
    c.receive_data(
        b"HTTP/1.0 200 OK\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 10\r\n"
        b"\r\n"
        b"123"
    )
    pump(c)
    c.receive_data(b"")
    with pytest.raises(RemoteProtocolError, match="without sending complete"):
        c.next_event()
    assert c.their_state is ERROR


def test_truncated_request_is_protocol_error_and_not_reusable() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 10\r\n"
        b"\r\n"
        b"123"
    )
    pump(c)
    c.receive_data(b"")
    with pytest.raises(RemoteProtocolError, match="without sending complete"):
        c.next_event()
    assert c.their_state is ERROR


def test_upgrade_switch_is_never_reused() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"GET /ws HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Upgrade: websocket\r\n"
        b"Connection: Upgrade\r\n"
        b"\r\n"
    )
    events = pump(c)
    assert type(events[0]) is Request
    wire = c.send(
        InformationalResponse(
            status_code=101,
            headers=[("Upgrade", "websocket"), ("Connection", "Upgrade")],
        )
    )
    assert wire.startswith(b"HTTP/1.1 101")
    assert c.states == {CLIENT: SWITCHED_PROTOCOL, SERVER: SWITCHED_PROTOCOL}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()
    assert c.next_event() is PAUSED


def test_connect_switch_is_never_reused() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"CONNECT example.com:443 HTTP/1.0\r\n" b"Connection: keep-alive\r\n" b"\r\n"
    )
    events = pump(c)
    assert type(events[0]) is Request
    # A successful CONNECT switches protocols; start_next_cycle must refuse.
    wire = c.send(
        Response(
            status_code=200,
            headers=[("Content-Length", "0")],
            http_version="1.0",
        )
    )
    # CONNECT 2xx is a switch proposal acceptance; the state machine moves to
    # SWITCHED_PROTOCOL rather than DONE/DONE.
    assert c.states[CLIENT] is SWITCHED_PROTOCOL
    assert c.states[SERVER] is SWITCHED_PROTOCOL
    assert wire.startswith(b"HTTP/1.0 200")
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


# ---------------------------------------------------------------------------
# HTTP/1.1 behavior is unaffected by the flag
# ---------------------------------------------------------------------------


def test_http11_cycle_unchanged_with_flag_enabled() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: keep-alive\r\n\r\n"
    )
    assert [type(e) for e in pump(c)] == [Request, EndOfMessage]

    # A default (1.1) response is still emitted as 1.1 and no extra
    # Connection header is injected (keep-alive is the 1.1 default).
    wire = c.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    assert wire == b"HTTP/1.1 200 \r\nContent-Length: 0\r\n\r\n"
    c.send(EndOfMessage())
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()

    c.receive_data(b"GET /two HTTP/1.1\r\nHost: example.com\r\n\r\n")
    assert cast(Request, pump(c)[0]).target == b"/two"


def test_http11_default_mode_still_reuses() -> None:
    c = Connection(SERVER)
    c.receive_data(b"GET /one HTTP/1.1\r\nHost: a\r\n\r\n")
    pump(c)
    c.send(Response(status_code=200, headers=[]))
    c.send(EndOfMessage())
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()
    c.receive_data(b"GET /two HTTP/1.1\r\nHost: a\r\n\r\n")
    assert cast(Request, pump(c)[0]).target == b"/two"


def test_client_side_optin_full_pair_two_cycles() -> None:
    # Both ends of an in-memory pair run the opt-in 1.0 mode, including the
    # client emitting genuine HTTP/1.0 request lines.
    client = Connection(CLIENT, allow_http10_keep_alive=True)
    server = Connection(SERVER, allow_http10_keep_alive=True)

    def cycle(
        path: bytes, response_headers: List[Tuple[str, str]], body: bytes
    ) -> None:
        req_wire = client.send(
            Request(
                method="GET",
                target=path,
                headers=[("Connection", "keep-alive")],
                http_version="1.0",
            )
        )
        req_wire += client.send(EndOfMessage())
        assert req_wire == (
            b"GET " + path + b" HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"
        )
        server.receive_data(req_wire)
        assert get_all_events(server) == [
            Request(
                method="GET",
                target=path,
                headers=[("connection", "keep-alive")],
                http_version="1.0",
            ),
            EndOfMessage(),
        ]

        resp_wire = server.send(
            Response(
                status_code=200,
                headers=list(response_headers),
                http_version="1.0",
            )
        )
        if body:
            resp_wire += server.send(Data(data=body))
        resp_wire += server.send(EndOfMessage())
        assert resp_wire.startswith(b"HTTP/1.0 200 ")
        assert b"Connection: keep-alive\r\n" in resp_wire
        assert server.states == {CLIENT: DONE, SERVER: DONE}

        client.receive_data(resp_wire)
        resp_events = get_all_events(client)
        assert type(resp_events[0]) is Response
        assert resp_events[0].http_version == b"1.0"
        assert b"keep-alive" in dict(resp_events[0].headers).get(b"connection", b"")
        assert type(resp_events[-1]) is EndOfMessage
        assert client.states == {CLIENT: DONE, SERVER: DONE}

        client.start_next_cycle()
        server.start_next_cycle()
        assert client.states == {CLIENT: IDLE, SERVER: IDLE}
        assert server.states == {CLIENT: IDLE, SERVER: IDLE}

    cycle(b"/one", [("Content-Length", "5")], b"hello")
    cycle(b"/two", [("Content-Length", "0")], b"")


def test_client_optin_rejects_http10_send_when_flag_off() -> None:
    # A default client Connection still only emits HTTP/1.1.
    c = Connection(CLIENT)
    with pytest.raises(LocalProtocolError, match="I only send HTTP/1.1"):
        c.send(
            Request(
                method="GET",
                target="/old",
                headers=[("Connection", "keep-alive")],
                http_version="1.0",
            )
        )
    assert c.our_state is ERROR


def test_alias_values_are_coerced_to_bool() -> None:
    # Truthy/falsy alias values behave like the canonical boolean flag.
    c_on = Connection(SERVER, http10_keep_alive=1)  # type: ignore[arg-type]
    assert c_on._allow_http10_keep_alive is True
    c_off = Connection(SERVER, allow_http10_keep_alive=True, http10_keep_alive=False)
    assert c_off._allow_http10_keep_alive is False
    c_default = Connection(SERVER)
    assert c_default._allow_http10_keep_alive is False
