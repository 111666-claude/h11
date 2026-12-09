"""Tests for the optional cumulative received-body budget.

The budget is configured with ``Connection(..., max_body_size=N)`` and
counts only actual message-body octets as they come out of the body
readers. It must behave identically for Content-Length, chunked, and
EOF-delimited framing, stay exact under arbitrary data splitting, be
inclusive at exactly the limit, and reset for every new request/response.
"""

from typing import List, Optional, Tuple

import pytest

from .._connection import Connection, NEED_DATA, PAUSED
from .._events import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Request,
    Response,
)
from .._state import CLIENT, DONE, ERROR, SERVER
from .._util import RemoteProtocolError
from .helpers import get_all_events

# The two fixed vectors from the task specification. With a budget of 4
# octets, both bodies below are 5 octets long and must be rejected at the
# fifth body octet; the chunked case also carries an X-Check trailer that
# must not be counted as body data.
CONTENT_LENGTH_5_ABCDE = (
    b"POST /upload HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Content-Length: 5\r\n"
    b"\r\n"
    b"abcde"
)

CHUNKED_AB_CDE_XCHECK = (
    b"POST /upload HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Transfer-Encoding: chunked\r\n"
    b"\r\n"
    b"2\r\nab\r\n"
    b"3\r\ncde\r\n"
    b"0\r\n"
    b"X-Check: ok\r\n"
    b"\r\n"
)

HTTP10_RESPONSE_ABCDE = b"HTTP/1.0 200 OK\r\n\r\nabcde"

CHUNKED_RESPONSE_AB_CDE = (
    b"HTTP/1.1 200 OK\r\n"
    b"Transfer-Encoding: chunked\r\n"
    b"\r\n"
    b"2\r\nab\r\n"
    b"3\r\ncde\r\n"
    b"0\r\n\r\n"
)


def _drain(conn: Connection) -> List[object]:
    """Drain events until NEED_DATA/PAUSED/ConnectionClosed."""
    events: List[object] = []
    while True:
        event = conn.next_event()
        if event in (NEED_DATA, PAUSED):
            break
        events.append(event)
        if type(event) is ConnectionClosed:
            break
    return events


def _drive_sliced(
    conn: Connection, data: bytes, step: int, eof: bool = False
) -> Tuple[bytes, Optional[RemoteProtocolError], bool]:
    """Feed ``data`` in slices of ``step`` bytes, pumping events after each.

    Returns the body octets actually delivered in Data events, the
    RemoteProtocolError raised by the budget (or None), and whether an
    EndOfMessage event was observed.
    """
    delivered = bytearray()
    error: Optional[RemoteProtocolError] = None
    saw_end = False
    try:
        for i in range(0, len(data), step):
            conn.receive_data(data[i : i + step])
            for event in _drain(conn):
                if type(event) is Data:
                    delivered += bytes(event.data)
                elif type(event) is EndOfMessage:
                    saw_end = True
        if eof:
            conn.receive_data(b"")
            for event in _drain(conn):
                if type(event) is Data:
                    delivered += bytes(event.data)
                elif type(event) is EndOfMessage:
                    saw_end = True
    except RemoteProtocolError as exc:
        error = exc
    return bytes(delivered), error, saw_end


def test_max_body_size_defaults_to_unlimited() -> None:
    # No argument -> historical behavior: a 100 KiB Content-Length body and
    # a chunked body with a large trailer both parse in full.
    conn = Connection(SERVER)
    assert conn._max_body_size is None

    body = b"z" * 100_000
    conn.receive_data(
        b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: "
        + str(len(body)).encode("ascii")
        + b"\r\n\r\n"
        + body
    )
    events = get_all_events(conn)
    assert events == [
        Request(
            method="POST",
            target="/",
            headers=[("Host", "a"), ("Content-Length", str(len(body)))],
        ),
        Data(data=body),
        EndOfMessage(),
    ]

    conn = Connection(SERVER)
    trailer = b"t" * 5000
    conn.receive_data(
        b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"5\r\nhello\r\n0\r\nX-Big: " + trailer + b"\r\n\r\n"
    )
    events = get_all_events(conn)
    assert [type(e) for e in events] == [
        Request,
        Data,
        EndOfMessage,
    ]
    assert events[-1] == EndOfMessage(headers=[("X-Big", trailer.decode("ascii"))])


def test_content_length_cap4_rejects_five_octet_body() -> None:
    conn = Connection(SERVER, max_body_size=4)
    conn.receive_data(CONTENT_LENGTH_5_ABCDE)

    # The request headers are delivered first, as usual.
    assert conn.next_event() == Request(
        method="POST",
        target="/upload",
        headers=[("Host", "example.com"), ("Content-Length", "5")],
    )

    # Consuming the 5-byte body against a 4-byte budget is a definite error.
    with pytest.raises(RemoteProtocolError) as exc_info:
        conn.next_event()
    exc = exc_info.value
    assert "max_body_size" in str(exc)
    assert exc.error_status_hint == 413

    # The receive-side state machine is now in ERROR and stays there.
    assert conn.their_state is ERROR
    with pytest.raises(RemoteProtocolError, match="peer state is ERROR"):
        conn.next_event()


def test_content_length_cap5_accepts_body_exactly_at_limit() -> None:
    conn = Connection(SERVER, max_body_size=5)
    conn.receive_data(CONTENT_LENGTH_5_ABCDE)
    assert get_all_events(conn) == [
        Request(
            method="POST",
            target="/upload",
            headers=[("Host", "example.com"), ("Content-Length", "5")],
        ),
        Data(data=b"abcde"),
        EndOfMessage(),
    ]


def test_chunked_cap4_rejects_at_fifth_octet_with_trailer() -> None:
    conn = Connection(SERVER, max_body_size=4)
    conn.receive_data(CHUNKED_AB_CDE_XCHECK)

    assert conn.next_event() == Request(
        method="POST",
        target="/upload",
        headers=[
            ("Host", "example.com"),
            ("Transfer-Encoding", "chunked"),
        ],
    )
    # The first chunk (2 body octets) is within budget and is delivered.
    assert conn.next_event() == Data(data=b"ab", chunk_start=True, chunk_end=True)
    # The second chunk's payload takes the cumulative count to 5, so the
    # call that extracts it raises before any Data for "cde" is returned;
    # the X-Check trailer is never reached.
    with pytest.raises(RemoteProtocolError) as exc_info:
        conn.next_event()
    assert exc_info.value.error_status_hint == 413
    assert conn.their_state is ERROR


def test_chunked_cap5_accepts_both_chunks_and_trailer() -> None:
    conn = Connection(SERVER, max_body_size=5)
    conn.receive_data(CHUNKED_AB_CDE_XCHECK)
    assert get_all_events(conn) == [
        Request(
            method="POST",
            target="/upload",
            headers=[
                ("Host", "example.com"),
                ("Transfer-Encoding", "chunked"),
            ],
        ),
        Data(data=b"ab", chunk_start=True, chunk_end=True),
        Data(data=b"cde", chunk_start=True, chunk_end=True),
        EndOfMessage(headers=[("X-Check", "ok")]),
    ]


def test_chunk_metadata_extensions_and_trailers_do_not_count() -> None:
    # Exactly 5 body octets, but lots of chunk framing, chunk extensions,
    # and trailer bytes. None of that may consume the body budget.
    raw = (
        b"POST / HTTP/1.1\r\n"
        b"Host: a\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"\r\n"
        b"2;ext=abcdef\r\nab\r\n"
        b"3;x=1\r\ncde\r\n"
        b"0\r\n"
        b"X-Check: " + b"t" * 5000 + b"\r\n"
        b"X-Other: y\r\n"
        b"\r\n"
    )
    conn = Connection(SERVER, max_body_size=5)
    conn.receive_data(raw)
    events = get_all_events(conn)

    body = b"".join(bytes(e.data) for e in events if type(e) is Data)
    assert body == b"abcde"
    end = [e for e in events if type(e) is EndOfMessage]
    assert len(end) == 1
    assert list(end[0].headers) == [
        (b"x-check", b"t" * 5000),
        (b"x-other", b"y"),
    ]


def test_zero_budget_allows_empty_bodies_only() -> None:
    # A zero budget is inclusive at zero: empty bodies complete.
    conn = Connection(SERVER, max_body_size=0)
    conn.receive_data(
        b"POST /empty-cl HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n"
    )
    assert get_all_events(conn) == [
        Request(
            method="POST",
            target="/empty-cl",
            headers=[("Host", "a"), ("Content-Length", "0")],
        ),
        EndOfMessage(),
    ]

    conn = Connection(SERVER, max_body_size=0)
    conn.receive_data(
        b"POST /empty-chunked HTTP/1.1\r\n"
        b"Host: a\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"0\r\nX-Check: z\r\n\r\n"
    )
    assert get_all_events(conn) == [
        Request(
            method="POST",
            target="/empty-chunked",
            headers=[("Host", "a"), ("Transfer-Encoding", "chunked")],
        ),
        EndOfMessage(headers=[("X-Check", "z")]),
    ]

    # A single body octet already crosses a zero budget.
    conn = Connection(SERVER, max_body_size=0)
    conn.receive_data(b"POST /one HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\n\r\nx")
    assert conn.next_event() == Request(
        method="POST",
        target="/one",
        headers=[("Host", "a"), ("Content-Length", "1")],
    )
    with pytest.raises(RemoteProtocolError):
        conn.next_event()


def test_eof_delimited_cap4_rejects_and_cap5_completes() -> None:
    # EOF-delimited bodies (HTTP/1.0 responses) count actual octets too.
    conn = Connection(CLIENT, max_body_size=4)
    conn.send(Request(method="GET", target="/", headers=[("Host", "a")]))
    conn.receive_data(HTTP10_RESPONSE_ABCDE)
    with pytest.raises(RemoteProtocolError):
        get_all_events(conn)

    conn = Connection(CLIENT, max_body_size=5)
    conn.send(Request(method="GET", target="/", headers=[("Host", "a")]))
    conn.receive_data(HTTP10_RESPONSE_ABCDE)
    events = get_all_events(conn)
    conn.receive_data(b"")
    events += get_all_events(conn)
    assert events == [
        Response(
            status_code=200,
            headers=[],
            http_version=b"1.0",
            reason=b"OK",
        ),
        Data(data=b"abcde"),
        EndOfMessage(),
        ConnectionClosed(),
    ]


def test_chunked_response_budget_applies_to_client_role() -> None:
    conn = Connection(CLIENT, max_body_size=4)
    conn.send(Request(method="GET", target="/", headers=[("Host", "a")]))
    conn.receive_data(CHUNKED_RESPONSE_AB_CDE)
    assert conn.next_event() == Response(
        status_code=200,
        headers=[("Transfer-Encoding", "chunked")],
        reason=b"OK",
    )
    assert conn.next_event() == Data(data=b"ab", chunk_start=True, chunk_end=True)
    with pytest.raises(RemoteProtocolError):
        conn.next_event()
    assert conn.their_state is ERROR


@pytest.mark.parametrize("step", [1, 2, 3, 5, 7, 13, 64])
@pytest.mark.parametrize(
    "raw",
    [CONTENT_LENGTH_5_ABCDE, CHUNKED_AB_CDE_XCHECK],
    ids=["content-length", "chunked"],
)
def test_over_cap_body_fails_only_at_first_crossing_under_splitting(
    raw: bytes, step: int
) -> None:
    conn = Connection(SERVER, max_body_size=4)
    delivered, error, _saw_end = _drive_sliced(conn, raw, step=step)
    assert error is not None
    assert error.error_status_hint == 413
    # The crossing read is suppressed, so the application never receives
    # more than the budget's worth of body octets.
    assert len(delivered) <= 4
    assert conn.their_state is ERROR


@pytest.mark.parametrize("step", [1, 2, 3, 5, 8, 64])
def test_exact_cap_body_completes_under_arbitrary_splitting(step: int) -> None:
    for raw, expected_body, eof in [
        (CONTENT_LENGTH_5_ABCDE, b"abcde", False),
        (CHUNKED_AB_CDE_XCHECK, b"abcde", False),
        (HTTP10_RESPONSE_ABCDE, b"abcde", True),
    ]:
        role = CLIENT if eof else SERVER
        conn = Connection(role, max_body_size=5)
        if eof:
            conn.send(Request(method="GET", target="/", headers=[("Host", "a")]))
        delivered, error, saw_end = _drive_sliced(conn, raw, step=step, eof=eof)
        assert error is None
        assert delivered == expected_body
        assert saw_end


def test_budget_resets_for_each_keep_alive_cycle() -> None:
    conn = Connection(SERVER, max_body_size=4)

    def server_reply() -> None:
        conn.send(Response(status_code=200, headers=[("Content-Length", "0")]))
        conn.send(EndOfMessage())

    # Cycle 1: a body of exactly 4 octets fits the budget.
    conn.receive_data(b"POST /1 HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\nabcd")
    events = get_all_events(conn)
    assert [type(e) for e in events] == [Request, Data, EndOfMessage]
    assert events[1] == Data(data=b"abcd")
    server_reply()
    assert conn.states == {CLIENT: DONE, SERVER: DONE}
    conn.start_next_cycle()

    # Cycle 2: another exactly-4 body is accepted -- the budget was reset.
    conn.receive_data(b"POST /2 HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\nwxyz")
    events = get_all_events(conn)
    assert events[1] == Data(data=b"wxyz")
    server_reply()
    conn.start_next_cycle()

    # Cycle 3: 5 octets against the same 4-octet budget is rejected, proving
    # the counter is per-cycle rather than connection-lifetime.
    conn.receive_data(CONTENT_LENGTH_5_ABCDE.replace(b"/upload", b"/3"))
    assert conn.next_event() == Request(
        method="POST",
        target="/3",
        headers=[("Host", "example.com"), ("Content-Length", "5")],
    )
    with pytest.raises(RemoteProtocolError):
        conn.next_event()
    assert conn.their_state is ERROR


def test_body_budget_is_independent_of_header_size_limit() -> None:
    # A tiny max_incomplete_event_size still governs oversized header
    # sections with its 431 hint; the generous body budget must not mask it.
    conn = Connection(SERVER, max_incomplete_event_size=100, max_body_size=10_000_000)
    conn.receive_data(b"GET / HTTP/1.1\r\nBig: ")
    conn.receive_data(b"a" * 4000)
    with pytest.raises(RemoteProtocolError) as exc_info:
        conn.next_event()
    assert exc_info.value.error_status_hint == 431

    # And conversely a normal-sized header section plus an over-budget body
    # fails with the body budget's 413 hint even when the header limit is
    # tight but sufficient.
    conn = Connection(SERVER, max_incomplete_event_size=100, max_body_size=4)
    conn.receive_data(CONTENT_LENGTH_5_ABCDE)
    assert conn.next_event() is not None  # the Request parses fine
    with pytest.raises(RemoteProtocolError) as exc_info:
        conn.next_event()
    assert exc_info.value.error_status_hint == 413


def test_positional_third_argument_sets_body_budget() -> None:
    # The parameter is a normal constructor argument after the existing
    # max_incomplete_event_size.
    conn = Connection(SERVER, 16 * 1024, 4)
    assert conn._max_incomplete_event_size == 16 * 1024
    assert conn._max_body_size == 4
    conn.receive_data(CONTENT_LENGTH_5_ABCDE)
    conn.next_event()
    with pytest.raises(RemoteProtocolError):
        conn.next_event()
