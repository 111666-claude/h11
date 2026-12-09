"""Tests for the opt-in strict trailer contract.

The feature is enabled explicitly via ``Connection(..., strict_trailers=True)``
(default ``False`` keeps h11's historical lenient behavior). When enabled for
``Transfer-Encoding: chunked`` messages, both the receive and send paths
enforce that:

* every trailer field that actually appears is named (case-insensitively) in
  the message's head ``Trailer:`` declaration -- the declaration only lists
  fields that *may* appear, so declared-but-absent names are fine; and
* no trailer field may affect framing or routing (``Content-Length``,
  ``Transfer-Encoding``, ``Host``, ``Connection``).

Validation must happen exactly when the trailer section is produced
(``next_event`` -> ``EndOfMessage``) or consumed (``send(EndOfMessage)``), and
must stay consistent no matter how the wire bytes are split into
``receive_data`` calls.
"""

from typing import Any, cast, List, Optional, Tuple

import pytest

from .._connection import Connection, NEED_DATA, PAUSED
from .._events import Data, EndOfMessage, Event, Request, Response
from .._headers import get_trailer_declaration
from .._readers import ChunkedReader
from .._receivebuffer import ReceiveBuffer
from .._state import CLIENT, ERROR, SERVER
from .._util import LocalProtocolError, RemoteProtocolError
from .._writers import ChunkedWriter

# A chunked POST whose head declares exactly one possible trailer. The body
# is one 5-byte chunk ("hello") followed by the zero chunk.
TRAILER_REQUEST_PREFIX = (
    b"POST /upload HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Transfer-Encoding: chunked\r\n"
    b"Trailer: X-Sum\r\n"
    b"\r\n"
    b"5\r\nhello\r\n"
)

VALID_TRAILER_VECTORS = [
    # (full wire data, expected trailer headers on EndOfMessage)
    (TRAILER_REQUEST_PREFIX + b"0\r\nX-Sum: yes\r\n\r\n", [("X-Sum", "yes")]),
    # Names compare case-insensitively on both sides of the contract.
    (TRAILER_REQUEST_PREFIX + b"0\r\nx-suM: yes\r\n\r\n", [("x-suM", "yes")]),
    # Declared but never sent: the declaration is not a requirement.
    (TRAILER_REQUEST_PREFIX + b"0\r\n\r\n", []),
]

INVALID_TRAILER_VECTORS = [
    # A field that was simply not declared (the core confusion case).
    TRAILER_REQUEST_PREFIX + b"0\r\nX-Other: no\r\n\r\n",
    # Framing / routing fields are forbidden even if someone declares them.
    TRAILER_REQUEST_PREFIX + b"0\r\nContent-Length: 9\r\n\r\n",
    TRAILER_REQUEST_PREFIX + b"0\r\ncontent-length: 9\r\n\r\n",
    TRAILER_REQUEST_PREFIX + b"0\r\nTransfer-Encoding: chunked\r\n\r\n",
    TRAILER_REQUEST_PREFIX + b"0\r\nHost: evil.example\r\n\r\n",
    TRAILER_REQUEST_PREFIX + b"0\r\nConnection: close\r\n\r\n",
]


def _drain(conn: Connection) -> List[Event]:
    events: List[Event] = []
    while True:
        event = conn.next_event()
        if event in (NEED_DATA, PAUSED):
            break
        events.append(cast(Event, event))
    return events


def _feed_buffer(data: bytes) -> ReceiveBuffer:
    buf = ReceiveBuffer()
    buf += data
    return buf


def _drive(
    data: bytes, *, chunk_size: Optional[int] = None, split_at: Optional[int] = None
) -> Tuple[Connection, List[Event], Optional[RemoteProtocolError]]:
    """Feed ``data`` to a strict server under one splitting schedule.

    Drains events after every ``receive_data`` call. Returns the connection,
    the events emitted before any failure, and the RemoteProtocolError (if
    any) raised while parsing.
    """
    conn = Connection(SERVER, strict_trailers=True)
    events: List[Event] = []
    error: Optional[RemoteProtocolError] = None

    if split_at is not None:
        chunks = [data[:split_at], data[split_at:]]
    elif chunk_size is not None:
        chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
    else:
        chunks = [data]

    for chunk in chunks:
        conn.receive_data(chunk)
        while True:
            try:
                event = conn.next_event()
            except RemoteProtocolError as exc:
                error = exc
                break
            if event in (NEED_DATA, PAUSED):
                break
            events.append(cast(Event, event))
        if error is not None:
            break
    return conn, events, error


def _connection_with_kwargs(**kwargs: Any) -> Connection:
    return Connection(SERVER, **kwargs)


# ---------------------------------------------------------------------------
# Declaration parsing
# ---------------------------------------------------------------------------


def test_get_trailer_declaration_parses_lists_and_multiple_headers() -> None:
    request = Request(
        method="POST",
        target="/",
        headers=[
            ("Host", "example.com"),
            ("Trailer", "X-Sum, X-Trace"),
            ("Trailer", "Z-Data"),
        ],
    )
    assert get_trailer_declaration(request.headers) == {
        b"x-sum",
        b"x-trace",
        b"z-data",
    }


def test_get_trailer_declaration_none_without_header() -> None:
    request = Request(method="POST", target="/", headers=[("Host", "example.com")])
    assert get_trailer_declaration(request.headers) is None

    empty_declaration = Request(
        method="POST",
        target="/",
        headers=[("Host", "example.com"), ("Trailer", "")],
    )
    assert get_trailer_declaration(empty_declaration.headers) == set()


# ---------------------------------------------------------------------------
# Receive side, Connection level
# ---------------------------------------------------------------------------


def test_strict_receive_accepts_declared_trailer() -> None:
    conn = Connection(SERVER, strict_trailers=True)
    conn.receive_data(VALID_TRAILER_VECTORS[0][0])
    events = _drain(conn)
    assert events[0] == Request(
        method="POST",
        target="/upload",
        headers=[
            ("Host", "example.com"),
            ("Transfer-Encoding", "chunked"),
            ("Trailer", "X-Sum"),
        ],
    )
    assert events[1] == Data(data=b"hello", chunk_start=True, chunk_end=True)
    assert events[2] == EndOfMessage(headers=[("X-Sum", "yes")])
    assert conn.their_state is not ERROR


def test_strict_receive_rejects_each_invalid_vector() -> None:
    for data in INVALID_TRAILER_VECTORS:
        conn, events, error = _drive(data)
        assert error is not None, data
        # The head request and body data were delivered before the trailer.
        assert type(events[0]) is Request
        assert any(type(event) is Data for event in events)
        assert not any(type(event) is EndOfMessage for event in events)
        # The connection is in the peer-ERROR state and stays there.
        assert conn.their_state is ERROR
        with pytest.raises(RemoteProtocolError):
            conn.next_event()


def test_strict_receive_declared_but_omitted_is_fine() -> None:
    _conn, events, error = _drive(VALID_TRAILER_VECTORS[2][0])
    assert error is None
    assert events[-1] == EndOfMessage()


def test_strict_receive_case_insensitive_name_matching() -> None:
    _conn, events, error = _drive(VALID_TRAILER_VECTORS[1][0])
    assert error is None
    assert events[-1] == EndOfMessage(headers=[("x-suM", "yes")])


def test_strict_receive_without_any_declaration_rejects_trailer() -> None:
    data = (
        b"POST / HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"\r\n"
        b"0\r\nX-Sum: yes\r\n\r\n"
    )
    conn, _events, error = _drive(data)
    assert isinstance(error, RemoteProtocolError)
    assert conn.their_state is ERROR


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 5, 8, 16])
def test_strict_receive_outcome_is_independent_of_chunking(
    chunk_size: int,
) -> None:
    for data, expected_trailers in VALID_TRAILER_VECTORS:
        _conn, events, error = _drive(data, chunk_size=chunk_size)
        assert error is None
        assert events[-1] == EndOfMessage(headers=expected_trailers)

    for data in INVALID_TRAILER_VECTORS:
        conn, _events, error = _drive(data, chunk_size=chunk_size)
        assert error is not None
        assert conn.their_state is ERROR


@pytest.mark.parametrize("data", INVALID_TRAILER_VECTORS)
def test_strict_receive_every_single_split_point_is_consistent(data: bytes) -> None:
    for split_at in range(1, len(data)):
        conn, _events, error = _drive(data, split_at=split_at)
        assert error is not None
        assert conn.their_state is ERROR


def test_strict_receive_byte_by_byte_error_arrives_on_final_byte() -> None:
    # The trailer block is only complete once its terminating blank line has
    # been fed; before that the parser must keep asking for more data.
    data = TRAILER_REQUEST_PREFIX + b"0\r\nX-Other: no\r\n\r\n"
    conn = Connection(SERVER, strict_trailers=True)
    saw_error_at: Optional[int] = None
    for i in range(len(data)):
        conn.receive_data(data[i : i + 1])
        try:
            _drain(conn)
        except RemoteProtocolError:
            saw_error_at = i
            break
    assert saw_error_at == len(data) - 1
    assert conn.their_state is ERROR


# ---------------------------------------------------------------------------
# Reader/writer unit level
# ---------------------------------------------------------------------------


def test_chunked_reader_default_is_lenient() -> None:
    reader = ChunkedReader()
    event = reader(_feed_buffer(b"0\r\nX-Other: no\r\n\r\n"))
    assert event == EndOfMessage(headers=[("X-Other", "no")])

    reader = ChunkedReader()
    event = reader(_feed_buffer(b"0\r\nContent-Length: 9\r\n\r\n"))
    assert event == EndOfMessage(headers=[("Content-Length", "9")])


def test_chunked_reader_strict_accepts_and_rejects() -> None:
    strict_reader = ChunkedReader(declared_trailers={b"x-sum"}, strict_trailers=True)
    event = strict_reader(_feed_buffer(b"0\r\nX-Sum: yes\r\n\r\n"))
    assert event == EndOfMessage(headers=[("X-Sum", "yes")])

    bad_reader = ChunkedReader(declared_trailers={b"x-sum"}, strict_trailers=True)
    with pytest.raises(LocalProtocolError):
        bad_reader(_feed_buffer(b"0\r\nX-Other: no\r\n\r\n"))

    forbidden_reader = ChunkedReader(
        declared_trailers={b"content-length"}, strict_trailers=True
    )
    with pytest.raises(LocalProtocolError):
        forbidden_reader(_feed_buffer(b"0\r\nContent-Length: 9\r\n\r\n"))


def _write_with(writer: ChunkedWriter, event: EndOfMessage) -> bytes:
    out: List[bytes] = []
    writer(event, out.append)
    return b"".join(out)


def test_chunked_writer_strict_validates_before_writing() -> None:
    writer = ChunkedWriter(declared_trailers={b"x-sum"}, strict_trailers=True)
    out: List[bytes] = []
    with pytest.raises(LocalProtocolError):
        writer(EndOfMessage(headers=[("X-Other", "no")]), out.append)
    # Nothing for the terminating chunk/trailer was emitted.
    assert out == []

    for bad in [
        [("Content-Length", "9")],
        [("Transfer-Encoding", "chunked")],
        [("Host", "evil")],
        [("Connection", "close")],
    ]:
        writer = ChunkedWriter(declared_trailers={b"x-sum"}, strict_trailers=True)
        out = []
        with pytest.raises(LocalProtocolError):
            writer(EndOfMessage(headers=bad), out.append)
        assert out == []

    good = ChunkedWriter(declared_trailers={b"x-sum"}, strict_trailers=True)
    assert _write_with(good, EndOfMessage(headers=[("X-Sum", "yes")])) == (
        b"0\r\nX-Sum: yes\r\n\r\n"
    )
    assert _write_with(good, EndOfMessage()) == b"0\r\n\r\n"

    # Lenient default writer keeps emitting arbitrary trailers.
    assert _write_with(ChunkedWriter(), EndOfMessage(headers=[("X-Other", "no")])) == (
        b"0\r\nX-Other: no\r\n\r\n"
    )


def test_chunked_writer_strict_without_declaration_rejects_all_trailers() -> None:
    # No Trailer: header in the head means nothing was promised, so even a
    # "custom" trailer field is rejected; an empty trailer section still goes.
    writer = ChunkedWriter(strict_trailers=True)
    out: List[bytes] = []
    with pytest.raises(LocalProtocolError):
        writer(EndOfMessage(headers=[("X-Sum", "yes")]), out.append)
    assert out == []
    assert _write_with(writer, EndOfMessage()) == b"0\r\n\r\n"

    # The same holds through a strict Connection whose chunked head has no
    # Trailer declaration.
    conn = Connection(CLIENT, strict_trailers=True)
    conn.send(
        Request(
            method="POST",
            target="/",
            headers=[("Host", "example.com"), ("Transfer-Encoding", "chunked")],
        )
    )
    with pytest.raises(LocalProtocolError):
        conn.send(EndOfMessage(headers=[("X-Sum", "yes")]))
    assert conn.our_state is ERROR


# ---------------------------------------------------------------------------
# Send side, Connection level
# ---------------------------------------------------------------------------


def _strict_client_with_request() -> Connection:
    conn = Connection(CLIENT, strict_trailers=True)
    conn.send(
        Request(
            method="POST",
            target="/upload",
            headers=[
                ("Host", "example.com"),
                ("Transfer-Encoding", "chunked"),
                ("Trailer", "X-Sum"),
            ],
        )
    )
    conn.send(Data(data=b"hello"))
    return conn


def test_strict_send_accepts_declared_trailer() -> None:
    conn = _strict_client_with_request()
    assert conn.send(EndOfMessage(headers=[("X-Sum", "yes")])) == (
        b"0\r\nX-Sum: yes\r\n\r\n"
    )


def test_strict_send_declared_but_omitted() -> None:
    conn = _strict_client_with_request()
    assert conn.send(EndOfMessage()) == b"0\r\n\r\n"


@pytest.mark.parametrize(
    "trailer",
    [
        [("X-Other", "no")],
        [("Content-Length", "9")],
        [("Transfer-Encoding", "chunked")],
        [("Host", "evil.example")],
        [("Connection", "close")],
    ],
)
def test_strict_send_rejects_at_end_of_message(
    trailer: List[Tuple[str, str]],
) -> None:
    conn = _strict_client_with_request()
    with pytest.raises(LocalProtocolError):
        conn.send(EndOfMessage(headers=trailer))
    assert conn.our_state is ERROR
    with pytest.raises(LocalProtocolError):
        conn.send(EndOfMessage())


def test_strict_send_case_insensitive() -> None:
    conn = _strict_client_with_request()
    assert conn.send(EndOfMessage(headers=[("x-sum", "yes")])) == (
        b"0\r\nx-sum: yes\r\n\r\n"
    )


def test_strict_mode_can_be_enabled_positionally_and_by_aliases() -> None:
    # Third positional argument is strict_trailers, right after
    # max_incomplete_event_size.
    conn = Connection(SERVER, 16 * 1024, True)
    conn.receive_data(TRAILER_REQUEST_PREFIX + b"0\r\nX-Other: no\r\n\r\n")
    with pytest.raises(RemoteProtocolError):
        _drain(conn)

    for kwargs in (
        {"strict_trailer": True},
        {"strict_trailer_fields": True},
        {"enforce_trailers": True},
        {"trailer_strict": True},
    ):
        conn = _connection_with_kwargs(**kwargs)
        conn.receive_data(TRAILER_REQUEST_PREFIX + b"0\r\nX-Other: no\r\n\r\n")
        with pytest.raises(RemoteProtocolError):
            _drain(conn)


# ---------------------------------------------------------------------------
# End-to-end through a strict client/server pair
# ---------------------------------------------------------------------------


def test_strict_pair_roundtrip_request_and_response() -> None:
    client = Connection(CLIENT, strict_trailers=True)
    server = Connection(SERVER, strict_trailers=True)

    request = Request(
        method="POST",
        target="/upload",
        headers=[
            ("Host", "example.com"),
            ("Transfer-Encoding", "chunked"),
            ("Trailer", "X-Sum"),
        ],
    )
    server.receive_data(client.send(request))
    server.receive_data(client.send(Data(data=b"hello")))
    server.receive_data(client.send(EndOfMessage(headers=[("X-Sum", "yes")])))

    server_events = _drain(server)
    assert server_events[0] == request
    assert server_events[-1] == EndOfMessage(headers=[("X-Sum", "yes")])

    response = Response(
        status_code=200,
        headers=[("Transfer-Encoding", "chunked"), ("Trailer", "X-Sum")],
    )
    client.receive_data(server.send(response))
    client.receive_data(server.send(Data(data=b"world")))
    client.receive_data(server.send(EndOfMessage(headers=[("X-Sum", "done")])))

    client_events = _drain(client)
    got_response = client_events[0]
    assert type(got_response) is Response
    assert (b"trailer", b"X-Sum") in got_response.headers
    assert client_events[-1] == EndOfMessage(headers=[("X-Sum", "done")])


def test_strict_sender_refusal_does_not_emit_bad_end_of_message() -> None:
    client = Connection(CLIENT, strict_trailers=True)
    head = client.send(
        Request(
            method="POST",
            target="/",
            headers=[
                ("Host", "example.com"),
                ("Transfer-Encoding", "chunked"),
                ("Trailer", "X-Sum"),
            ],
        )
    )
    body = client.send(Data(data=b"hello"))
    with pytest.raises(LocalProtocolError):
        client.send(EndOfMessage(headers=[("X-Other", "no")]))
    assert client.our_state is ERROR

    # The wire only ever carried the head and the body chunk; a strict peer
    # parses those and is still waiting for the zero chunk/trailer section.
    server = Connection(SERVER, strict_trailers=True)
    server.receive_data(head + body)
    events = _drain(server)
    assert type(events[0]) is Request
    assert any(type(event) is Data for event in events)
    assert server.next_event() is NEED_DATA


# ---------------------------------------------------------------------------
# Compatibility: default lenient mode and non-chunked framing
# ---------------------------------------------------------------------------


def test_default_mode_remains_lenient_on_receive() -> None:
    prefix = (
        b"POST / HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"Trailer: X-Sum\r\n\r\n"
    )
    for trailer, expected in [
        (b"0\r\nX-Other: no\r\n\r\n", [("X-Other", "no")]),
        (b"0\r\nContent-Length: 9\r\n\r\n", [("Content-Length", "9")]),
    ]:
        conn = Connection(SERVER)  # strict_trailers defaults to False
        conn.receive_data(prefix + trailer)
        events = _drain(conn)
        assert events[-1] == EndOfMessage(headers=expected)


def test_default_mode_remains_lenient_on_send() -> None:
    conn = Connection(CLIENT)
    conn.send(
        Request(
            method="POST",
            target="/",
            headers=[
                ("Host", "example.com"),
                ("Transfer-Encoding", "chunked"),
                ("Trailer", "X-Sum"),
            ],
        )
    )
    conn.send(Data(data=b"hi"))
    assert conn.send(EndOfMessage(headers=[("X-Other", "no")])) == (
        b"0\r\nX-Other: no\r\n\r\n"
    )


def test_strict_mode_does_not_change_content_length_framing() -> None:
    client = Connection(CLIENT, strict_trailers=True)
    client.send(
        Request(
            method="POST",
            target="/",
            headers=[("Host", "example.com"), ("Content-Length", "5")],
        )
    )
    client.send(Data(data=b"hello"))
    assert client.send(EndOfMessage()) == b""

    server = Connection(SERVER, strict_trailers=True)
    server.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
    events = _drain(server)
    assert events == [
        Request(method="GET", target="/", headers=[("host", "example.com")]),
        EndOfMessage(),
    ]


def test_strict_trailer_contract_resets_between_keepalive_cycles() -> None:
    client = Connection(CLIENT, strict_trailers=True)
    server = Connection(SERVER, strict_trailers=True)

    for cycle, trailer_name in enumerate((b"X-Sum", b"X-Trace"), start=1):
        name = trailer_name.decode("ascii")
        request = Request(
            method="POST",
            target=f"/cycle-{cycle}",
            headers=[
                ("Host", "example.com"),
                ("Transfer-Encoding", "chunked"),
                ("Trailer", name),
            ],
        )
        server.receive_data(client.send(request))
        server.receive_data(client.send(Data(data=b"body")))
        server.receive_data(client.send(EndOfMessage(headers=[(trailer_name, b"ok")])))
        server_events = _drain(server)
        assert server_events[-1] == EndOfMessage(headers=[(trailer_name, b"ok")])

        response = Response(
            status_code=200,
            headers=[("Transfer-Encoding", "chunked"), ("Trailer", name)],
        )
        client.receive_data(server.send(response))
        client.receive_data(server.send(Data(data=b"reply")))
        client.receive_data(
            server.send(EndOfMessage(headers=[(trailer_name, b"done")]))
        )
        client_events = _drain(client)
        assert client_events[-1] == EndOfMessage(headers=[(trailer_name, b"done")])

        client.start_next_cycle()
        server.start_next_cycle()
