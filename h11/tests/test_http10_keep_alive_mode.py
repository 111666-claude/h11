"""Tests for the opt-in HTTP/1.0 persistent-connection (keep-alive) mode.

The historical h11 behavior is that any HTTP/1.0 peer forces the connection
into MUST_CLOSE after the first cycle, and h11 refuses to emit HTTP/1.0
status lines at all. ``Connection(..., allow_http10_keep_alive=True)`` adds
an explicitly enabled mode in which an HTTP/1.0 connection can be reused
when both sides explicitly agree to keep-alive *and* both messages have a
self-delimiting length. All of the old semantics -- HTTP/1.1 keep-alive and
the default HTTP/1.0 close-on-each-cycle behavior -- are unchanged.
"""

from typing import cast, Dict, List, Tuple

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


def pump_events(conn: Connection) -> List[Event]:
    """Drain next_event() until NEED_DATA/PAUSED/ConnectionClosed."""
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
    """Feed *data* one byte at a time, pumping the parser after each byte."""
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


def complete_http10_zero_length_response(
    server: Connection, *, include_keep_alive_header: bool = False
) -> bytes:
    """Send the fixed length-0 HTTP/1.0 response and its EndOfMessage."""
    headers = [("Content-Length", "0")]
    if include_keep_alive_header:
        headers.insert(0, ("Connection", "keep-alive"))
    wire = server.send(Response(status_code=200, headers=headers, http_version="1.0"))
    wire += server.send(EndOfMessage())
    return wire


# ---------------------------------------------------------------------------
# Default behavior is unchanged
# ---------------------------------------------------------------------------


def test_default_http10_keepalive_enters_must_close() -> None:
    # Requirement 3, first half: with the default configuration the fixed
    # GET /one HTTP/1.0 + Connection: keep-alive scenario still goes straight
    # to MUST_CLOSE.
    c = Connection(SERVER)
    events = []
    c.receive_data(ONE_REQUEST)
    events.extend(pump_events(c))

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
    assert c.states[CLIENT] is MUST_CLOSE

    # The default Connection still refuses to emit an HTTP/1.0 response line.
    with pytest.raises(LocalProtocolError, match="I only send HTTP/1.1"):
        c.send(
            Response(
                status_code=200,
                headers=[("Content-Length", "0")],
                http_version="1.0",
            )
        )
    # The failed send marks our (server) state as ERROR, as usual.
    assert c.our_state is ERROR


def test_keep_alive_helper_defaults_to_old_http10_behavior() -> None:
    # The module-level helper keeps its old one-argument behavior.
    assert not _keep_alive(
        Request(method="GET", target="/", headers=[], http_version="1.0")
    )
    assert not _keep_alive(Response(status_code=200, headers=[], http_version="1.0"))
    # HTTP/1.1 semantics are untouched by the flag...
    assert _keep_alive(Request(method="GET", target="/", headers=[("Host", "a")]))
    assert (
        _keep_alive(
            Request(
                method="GET",
                target="/",
                headers=[("Host", "a"), ("Connection", "close")],
            )
        )
        is False
    )
    # ...and even with the flag on, close always wins.
    assert not _keep_alive(
        Request(
            method="GET",
            target="/",
            headers=[("Connection", "keep-alive, close")],
            http_version="1.0",
        ),
        allow_http10_keep_alive=True,
    )


# ---------------------------------------------------------------------------
# The opt-in mode: the fixed requirement-3 scenario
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
def test_http10_keepalive_enabled_allows_second_cycle(
    kwargs: Dict[str, bool],
) -> None:
    c = Connection(SERVER, **kwargs)

    c.receive_data(ONE_REQUEST)
    events = pump_events(c)
    assert events == [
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
    # adds the server's explicit Connection: keep-alive agreement.
    wire = complete_http10_zero_length_response(c)
    assert wire == (
        b"HTTP/1.0 200 \r\n"
        b"Content-Length: 0\r\n"
        b"Connection: keep-alive\r\n"
        b"\r\n"
    )
    assert c.states == {CLIENT: DONE, SERVER: DONE}

    c.start_next_cycle()
    assert c.states == {CLIENT: IDLE, SERVER: IDLE}

    # The next request on the same connection parses fine.
    c.receive_data(TWO_REQUEST)
    events = pump_events(c)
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


def test_http10_keepalive_with_explicit_response_header_preserves_wire() -> None:
    # If the application already put Connection: keep-alive on the response,
    # h11 must not rewrite or reorder the headers.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump_events(c)
    wire = complete_http10_zero_length_response(c, include_keep_alive_header=True)
    assert wire == (
        b"HTTP/1.0 200 \r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 0\r\n"
        b"\r\n"
    )
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()
    c.receive_data(TWO_REQUEST)
    assert any(type(e) is Request and e.target == b"/two" for e in pump_events(c))


def test_http10_keepalive_two_cycles_with_content_length_body() -> None:
    # A POST with a definite request body and a response with a definite
    # body both cycle cleanly, and the body bytes are not confused with the
    # next request.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    first = (
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 5\r\n"
        b"\r\n"
        b"hello"
    )
    c.receive_data(first)
    events = pump_events(c)
    assert events == [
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
    events = pump_events(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/two"


# ---------------------------------------------------------------------------
# Pipelined bytes already in the receive buffer
# ---------------------------------------------------------------------------


def test_http10_keepalive_next_request_in_same_buffer_not_swallowed() -> None:
    # Both requests arrive in a single receive_data() call, with the second
    # one sitting right after the first (bodyless) message.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST + TWO_REQUEST)

    events = pump_events(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/one"
    # We are DONE for the client role but there is still buffered data, so
    # the parser pauses instead of swallowing /two as part of /one.
    assert c.next_event() is PAUSED
    assert bytes(c.trailing_data[0]).startswith(b"GET /two")

    complete_http10_zero_length_response(c)
    c.start_next_cycle()

    events = pump_events(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]
    assert cast(Request, events[0]).target == b"/two"
    assert bytes(c.trailing_data[0]) == b""


def test_http10_keepalive_pipelined_after_nonzero_body() -> None:
    # The previous request has a Content-Length body; the next request is
    # concatenated immediately after exactly those body bytes. The
    # ContentLengthReader must consume precisely the declared length.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    stream = (
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 5\r\n"
        b"\r\n"
        b"hello" + TWO_REQUEST
    )
    c.receive_data(stream)
    events = pump_events(c)
    assert events == [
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
    assert c.next_event() is PAUSED
    assert bytes(c.trailing_data[0]) == TWO_REQUEST

    complete_http10_zero_length_response(c)
    c.start_next_cycle()
    events = pump_events(c)
    assert cast(Request, events[0]).target == b"/two"


# ---------------------------------------------------------------------------
# Byte-by-byte input
# ---------------------------------------------------------------------------


def test_http10_keepalive_byte_by_byte_server() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    events = feed_byte_by_byte(c, ONE_REQUEST)
    assert events == [
        Request(
            method="GET",
            target="/one",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]
    assert c.their_state is DONE

    complete_http10_zero_length_response(c)
    c.start_next_cycle()

    events = feed_byte_by_byte(c, TWO_REQUEST)
    assert events == [
        Request(
            method="GET",
            target="/two",
            headers=[("connection", "keep-alive")],
            http_version="1.0",
        ),
        EndOfMessage(),
    ]


def test_http10_keepalive_byte_by_byte_lengthless_response() -> None:
    # Byte-at-a-time delivery of a lengthless (EOF-framed) response must
    # still end in MUST_CLOSE/CLOSED, never a reuse.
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
    # The response had no Content-Length, so keep-alive is already off.
    assert c.our_state is MUST_CLOSE

    c.receive_data(b"")
    events = pump_events(c)
    assert [type(e) for e in events] == [EndOfMessage, ConnectionClosed]
    assert c.their_state is CLOSED
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


# ---------------------------------------------------------------------------
# Non-reusable cases from requirement 2
# ---------------------------------------------------------------------------


def test_http10_keepalive_lengthless_eof_response_cannot_reuse() -> None:
    # Client side: the server agrees with keep-alive but omits any length, so
    # the body is delimited by EOF. Reuse is impossible.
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
    events = pump_events(c)
    assert [type(e) for e in events[:2]] == [Response, Data]
    assert c.our_state is MUST_CLOSE

    c.receive_data(b"")
    events = pump_events(c)
    assert [type(e) for e in events] == [EndOfMessage, ConnectionClosed]
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: CLOSED}
    with pytest.raises(LocalProtocolError, match="not in a reusable state"):
        c.start_next_cycle()


def test_http10_keepalive_server_sending_lengthless_response_closes() -> None:
    # Server side: responding to an HTTP/1.0 keep-alive request with a body
    # but no Content-Length selects EOF framing and h11 adds Connection:
    # close; the cycle ends in MUST_CLOSE.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump_events(c)

    wire = c.send(Response(status_code=200, headers=[], http_version="1.0"))
    assert wire == b"HTTP/1.0 200 \r\nConnection: close\r\n\r\n"
    assert c.send(Data(data=b"body")) == b"body"
    c.send(EndOfMessage())
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


def test_http10_keepalive_without_explicit_token_closes() -> None:
    # Even with the mode enabled, an HTTP/1.0 request that does not
    # explicitly say Connection: keep-alive falls back to the HTTP/1.0
    # default (close): "both sides explicitly agree" is mandatory.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(b"GET /one HTTP/1.0\r\n\r\n")
    events = pump_events(c)
    assert events == [
        Request(method="GET", target="/one", headers=[], http_version="1.0"),
        EndOfMessage(),
    ]
    assert c.their_state is MUST_CLOSE

    wire = complete_http10_zero_length_response(c)
    assert wire == (
        b"HTTP/1.0 200 \r\n" b"Content-Length: 0\r\n" b"Connection: close\r\n" b"\r\n"
    )
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()

    # The helper also rejects the negotiation directly.
    assert not _keep_alive(
        Request(method="GET", target="/", headers=[], http_version="1.0"),
        allow_http10_keep_alive=True,
    )


@pytest.mark.parametrize(
    "request_bytes",
    [
        b"GET /one HTTP/1.0\r\nConnection: close\r\n\r\n",
        b"GET /one HTTP/1.0\r\nConnection: keep-alive, close\r\n\r\n",
        b"GET /one HTTP/1.0\r\nConnection: CLOSE\r\n\r\n",
    ],
)
def test_http10_keepalive_request_close_forces_close(request_bytes: bytes) -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(request_bytes)
    events = pump_events(c)
    assert type(events[0]) is Request
    assert c.their_state is MUST_CLOSE

    wire = complete_http10_zero_length_response(c)
    assert b"Connection: close\r\n" in wire
    assert b"keep-alive" not in wire.split(b"\r\n\r\n")[0]
    # The helper already sent the EndOfMessage; both roles converge on
    # MUST_CLOSE and a new cycle cannot start.
    assert c.states == {CLIENT: MUST_CLOSE, SERVER: MUST_CLOSE}
    with pytest.raises(LocalProtocolError):
        c.start_next_cycle()


def test_http10_keepalive_response_close_forces_close() -> None:
    # The server explicitly sets Connection: close on its 1.0 response even
    # though the request offered keep-alive.
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(ONE_REQUEST)
    pump_events(c)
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


def test_http10_keepalive_truncated_response_is_error() -> None:
    # A declared Content-Length that is not fulfilled before EOF is a
    # RemoteProtocolError and leaves the peer state in ERROR; no reuse.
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
    pump_events(c)
    c.receive_data(b"")
    with pytest.raises(RemoteProtocolError, match="without sending complete"):
        c.next_event()
    assert c.their_state is ERROR


def test_http10_keepalive_truncated_request_is_error() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"POST /one HTTP/1.0\r\n"
        b"Connection: keep-alive\r\n"
        b"Content-Length: 10\r\n"
        b"\r\n"
        b"123"
    )
    pump_events(c)
    c.receive_data(b"")
    with pytest.raises(RemoteProtocolError, match="without sending complete"):
        c.next_event()
    assert c.their_state is ERROR


def test_http10_keepalive_upgrade_cannot_be_reused() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"GET /ws HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Upgrade: websocket\r\n"
        b"Connection: Upgrade\r\n"
        b"\r\n"
    )
    events = pump_events(c)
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


# ---------------------------------------------------------------------------
# HTTP/1.1 behavior is unaffected by the flag
# ---------------------------------------------------------------------------


def test_http11_cycle_unchanged_with_flag_enabled() -> None:
    c = Connection(SERVER, allow_http10_keep_alive=True)
    c.receive_data(
        b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: keep-alive\r\n\r\n"
    )
    events = pump_events(c)
    assert [type(e) for e in events] == [Request, EndOfMessage]

    # A default (1.1) response is still emitted as 1.1 and no extra
    # Connection header is injected (keep-alive is the 1.1 default).
    wire = c.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    assert wire == b"HTTP/1.1 200 \r\nContent-Length: 0\r\n\r\n"
    c.send(EndOfMessage())
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()

    c.receive_data(b"GET /two HTTP/1.1\r\nHost: example.com\r\n\r\n")
    events = pump_events(c)
    assert cast(Request, events[0]).target == b"/two"


def test_http11_default_mode_still_reuses() -> None:
    # Sanity check that ordinary HTTP/1.1 keep-alive works with the flag
    # off (the upstream behavior this feature must not disturb).
    c = Connection(SERVER)
    c.receive_data(b"GET /one HTTP/1.1\r\nHost: a\r\n\r\n")
    pump_events(c)
    c.send(Response(status_code=200, headers=[]))
    c.send(EndOfMessage())
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()
    c.receive_data(b"GET /two HTTP/1.1\r\nHost: a\r\n\r\n")
    events = pump_events(c)
    assert cast(Request, events[0]).target == b"/two"


# ---------------------------------------------------------------------------
# Full in-memory client/server pair speaking HTTP/1.0 keep-alive
# ---------------------------------------------------------------------------


def test_http10_keepalive_full_pair_two_cycles() -> None:
    client = Connection(CLIENT, allow_http10_keep_alive=True)
    server = Connection(SERVER, allow_http10_keep_alive=True)

    def run_cycle(
        path: bytes, response_headers: List[Tuple[str, str]], body: bytes
    ) -> None:
        # Client -> server: an explicit HTTP/1.0 keep-alive request.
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
        req_events = get_all_events(server)
        assert req_events == [
            Request(
                method="GET",
                target=path,
                headers=[("connection", "keep-alive")],
                http_version="1.0",
            ),
            EndOfMessage(),
        ]

        # Server -> client: a definite-length HTTP/1.0 response. The server
        # does not set Connection itself; h11 negotiates keep-alive.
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

    run_cycle(b"/one", [("Content-Length", "5")], b"hello")
    run_cycle(b"/two", [("Content-Length", "0")], b"")
