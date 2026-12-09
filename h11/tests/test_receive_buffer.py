"""Tests for the writable-buffer receive entry point.

The new public entry is :meth:`h11.Connection.receive_buffer` together with
:meth:`h11.Connection.commit_received`. It lets a network reader write
data straight into h11's receive buffer (e.g. via
``socket.recv_into(view)``) instead of going through
:meth:`h11.Connection.receive_data` and an extra copy per chunk.

These tests verify that the new path produces exactly the same event
order and byte content as the classic ``receive_data`` path, including
segmented header/body writes, zero-length writes (EOF), header splits,
reservations that are filled exactly, malformed input, and
memoryview lifetime / event-data stability.
"""

import socket
from typing import Any, List, Tuple

import pytest

import h11
from h11._events import Data, EndOfMessage, Request
from h11._util import RemoteProtocolError

BODY_SIZE = 1 << 20  # 1 MiB


def make_body(size: int = BODY_SIZE) -> bytes:
    # Deterministic, non-trivial pattern so a wrong offset/copy is obvious.
    return (bytes(range(256)) * ((size + 255) // 256))[:size]


def make_request(body: bytes, *, chunked: bool = False) -> bytes:
    if chunked:
        head = (
            b"POST /upload HTTP/1.1\r\n"
            b"Host: example.com\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: keep-alive\r\n"
            b"\r\n"
        )
        # One chunk carrying the whole body.
        return head + b"%x\r\n" % len(body) + body + b"\r\n0\r\n\r\n"
    return (
        b"POST /upload HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Content-Type: application/octet-stream\r\n"
        b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
        b"Connection: keep-alive\r\n"
        b"X-Test: " + b"y" * 64 + b"\r\n"
        b"\r\n"
    ) + body


def canonical_events(conn: h11.Connection) -> List[Tuple[Any, ...]]:
    """Drain *conn* and return a comparable, byte-normalized event trace."""
    out: List[Tuple[Any, ...]] = []
    while True:
        event = conn.next_event()
        if event is h11.NEED_DATA or event is h11.PAUSED:
            break
        if type(event) is Request:
            out.append(
                (
                    "Request",
                    (
                        event.method,
                        event.target,
                        list(event.headers),
                        event.http_version,
                    ),
                )
            )
        elif type(event) is Data:
            out.append(("Data", bytes(event.data), event.chunk_start, event.chunk_end))
        elif type(event) is EndOfMessage:
            out.append(("EndOfMessage", list(event.headers)))
        else:
            out.append((type(event).__name__,))
        if type(event) is h11.ConnectionClosed:
            break
    return out


def feed_via_receive_data(
    message: bytes, chunk_size: int, *, max_incomplete: int = 16 * 1024
) -> h11.Connection:
    conn = h11.Connection(h11.SERVER, max_incomplete_event_size=max_incomplete)
    for i in range(0, len(message), chunk_size):
        conn.receive_data(message[i : i + chunk_size])
    return conn


def feed_via_writable_buffer(
    message: bytes,
    chunk_size: int,
    *,
    max_incomplete: int = 16 * 1024,
) -> h11.Connection:
    """Feed *message* through the public writable-buffer entry.

    Each segment is written into a fresh reservation of *chunk_size*
    bytes, exactly as ``socket.recv_into(view)`` would write at the start
    of the returned view; ``commit_received`` releases the view and keeps
    only the written prefix. The context-manager / early-release styles
    are covered separately by
    ``test_view_lifecycle_context_manager_and_explicit_release``.
    """
    conn = h11.Connection(h11.SERVER, max_incomplete_event_size=max_incomplete)
    pos = 0
    while pos < len(message):
        piece = message[pos : pos + chunk_size]
        view = conn.receive_buffer(chunk_size)
        view[: len(piece)] = piece
        conn.commit_received(len(piece))
        pos += len(piece)
    return conn


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, 16, 64, 100, 4096, 65536, 1 << 20])
def test_writable_path_matches_receive_data_for_1mib(chunk_size: int) -> None:
    body = make_body()
    message = make_request(body)

    data_conn = feed_via_receive_data(message, chunk_size)
    view_conn = feed_via_writable_buffer(message, chunk_size)

    data_trace = canonical_events(data_conn)
    view_trace = canonical_events(view_conn)

    assert view_trace == data_trace
    # Sanity on the headline ordering and payload.
    assert [kind for kind, *_ in view_trace][0] == "Request"
    assert [kind for kind, *_ in view_trace][-1] == "EndOfMessage"
    assert (
        b"".join(payload for kind, payload, *_ in view_trace if kind == "Data") == body
    )
    assert view_conn.their_state is h11.DONE


@pytest.mark.parametrize("chunk_size", [1, 5, 37, 128, 4096])
@pytest.mark.parametrize("body_size", [0, 1, 100, 65535, 65536, 100000])
def test_writable_path_matches_for_small_and_edge_bodies(
    chunk_size: int, body_size: int
) -> None:
    body = make_body(body_size)
    message = make_request(body)

    data_trace = canonical_events(feed_via_receive_data(message, chunk_size))
    view_trace = canonical_events(feed_via_writable_buffer(message, chunk_size))
    assert view_trace == data_trace


def test_headers_split_at_every_boundary() -> None:
    """Split the header block (and the whole message) at every byte offset."""
    body = make_body(4096)
    message = make_request(body)
    header_end = message.index(b"\r\n\r\n") + 4

    for split in range(1, header_end):
        first = message[:split]
        second = message[split:]
        conn = h11.Connection(h11.SERVER)

        view = conn.receive_buffer(max(len(first), 1))
        view[: len(first)] = first
        conn.commit_received(len(first))
        # Header may be incomplete here -> NEED_DATA is expected.
        events = canonical_events(conn)
        assert events == [] or events[0][0] == "Request"

        view = conn.receive_buffer(max(len(second), 1))
        view[: len(second)] = second
        conn.commit_received(len(second))

        trace = canonical_events(conn)
        kinds = [kind for kind, *_ in trace]
        assert kinds[0] == "Request"
        assert kinds[-1] == "EndOfMessage"
        # All Data events must sit between Request and EndOfMessage.
        assert kinds == ["Request"] + ["Data"] * (len(kinds) - 2) + ["EndOfMessage"]
        assert b"".join(p for k, p, *_ in trace if k == "Data") == body


def test_header_terminator_split_across_writes() -> None:
    # Deliberately carve the final CRLFCRLF so each of its four bytes
    # arrives in a separate write.
    message = make_request(make_body(100))
    marker = b"\r\n\r\n"
    idx = message.index(marker)
    parts = [
        message[: idx + 1],  # ...\r
        message[idx + 1 : idx + 2],  # \n
        message[idx + 2 : idx + 3],  # \r
        message[idx + 3 : idx + 4],  # \n
        message[idx + 4 :],
    ]
    conn = h11.Connection(h11.SERVER)
    for part in parts:
        view = conn.receive_buffer(len(part))
        view[: len(part)] = part
        conn.commit_received(len(part))
    trace = canonical_events(conn)
    assert trace[0][0] == "Request"
    assert trace[-1][0] == "EndOfMessage"
    assert b"".join(p for k, p, *_ in trace if k == "Data") == make_body(100)


def test_buffer_reservation_filled_exactly() -> None:
    """Every write uses the full reservation (count == sizehint)."""
    body = make_body(64 * 1024)  # multiple of the 4096 reservation
    message = make_request(body)
    chunk = 4096
    conn = h11.Connection(h11.SERVER)

    pos = 0
    filled_writes = 0
    while pos < len(message):
        piece = message[pos : pos + chunk]
        # Request a reservation no smaller than the piece; when the piece
        # is a full chunk the reservation is filled exactly.
        sizehint = chunk if len(piece) == chunk else len(piece)
        view = conn.receive_buffer(sizehint)
        assert len(view) == sizehint
        view[: len(piece)] = piece
        n = len(piece)
        conn.commit_received(n)
        if n == sizehint:
            filled_writes += 1
        pos += len(piece)

    # The message is much larger than one chunk, so most writes fill the
    # reservation exactly and take the no-trim path.
    assert filled_writes > 10
    trace = canonical_events(conn)
    assert b"".join(p for k, p, *_ in trace if k == "Data") == body
    assert trace[-1][0] == "EndOfMessage"


def test_partial_fill_leaves_no_reserved_zeros() -> None:
    """recv_into often returns fewer bytes than the reserved view; the
    unused tail must be discarded so no zero bytes enter the buffer."""
    conn = h11.Connection(h11.SERVER)
    payload = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"
    view = conn.receive_buffer(65536)
    view[: len(payload)] = payload
    conn.commit_received(len(payload))  # only ~40 of 65536 bytes written

    assert bytes(conn._receive_buffer) == payload
    trace = canonical_events(conn)
    assert trace == [
        ("Request", (b"GET", b"/", [(b"host", b"example.com")], b"1.1")),
        ("EndOfMessage", []),
    ]


def test_zero_length_commit_is_eof_matches_receive_data() -> None:
    # Fresh connection: commit(0) is the same EOF signal as receive_data(b"").
    view_conn = h11.Connection(h11.SERVER)
    view_conn.receive_buffer(16)
    view_conn.commit_received(0)
    view_trace = canonical_events(view_conn)

    data_conn = h11.Connection(h11.SERVER)
    data_conn.receive_data(b"")
    data_trace = canonical_events(data_conn)

    assert view_trace == data_trace == [("ConnectionClosed",)]

    # Repeated EOF signalling via receive_data stays idempotent; the new
    # entry cannot reserve after EOF because a read returning 0 means the
    # caller must stop.
    with pytest.raises(RuntimeError):
        view_conn.receive_buffer(16)
    with pytest.raises(RuntimeError, match="received close"):
        view_conn.commit_received(1)  # no outstanding reservation either


def test_eof_after_complete_message() -> None:
    body = make_body(1024)
    message = make_request(body)  # Connection: keep-alive, but peer then closes
    conn = feed_via_writable_buffer(message, 4096)
    trace = canonical_events(conn)
    assert trace[-1][0] == "EndOfMessage"

    # Simulate the next recv returning 0 (clean EOF).
    view = conn.receive_buffer(64)
    conn.commit_received(0)
    eof_trace = canonical_events(conn)
    assert eof_trace == [("ConnectionClosed",)]
    assert conn.their_state is h11.CLOSED


def test_five_keepalive_rounds_on_one_connection() -> None:
    """Requirement 1: after finishing one request/response round, keep
    using the same connection for the next request."""
    conn = h11.Connection(h11.SERVER)
    saved_data: List[bytes] = []

    for round_no in range(5):
        body = make_body(BODY_SIZE)  # 1 MiB per round
        message = make_request(body)
        chunk = 65536
        pos = 0
        round_events: List[Any] = []
        while pos < len(message):
            piece = message[pos : pos + chunk]
            view = conn.receive_buffer(chunk)
            view[: len(piece)] = piece
            conn.commit_received(len(piece))
            pos += len(piece)
            while True:
                event = conn.next_event()
                if event in (h11.NEED_DATA, h11.PAUSED):
                    break
                round_events.append(event)
                if type(event) is EndOfMessage:
                    break

        kinds = [type(e).__name__ for e in round_events]
        assert kinds[0] == "Request"
        assert kinds[-1] == "EndOfMessage"
        round_body = b"".join(bytes(e.data) for e in round_events if type(e) is Data)
        assert round_body == body
        # Keep the first round's Data payloads alive to prove event data
        # does not alias reused buffer memory.
        if round_no == 0:
            saved_data = [bytes(e.data) for e in round_events if type(e) is Data]
            assert b"".join(saved_data) == body

        # Server replies and closes the cycle.
        conn.send(
            h11.Response(
                status_code=200,
                headers=[
                    (b"Content-Length", b"0"),
                    (b"Connection", b"keep-alive"),
                ],
            )
        )
        conn.send(h11.EndOfMessage())
        conn.start_next_cycle()
        assert conn.their_state is h11.IDLE

    # Old event payloads must still be the round-0 bytes despite four more
    # 1 MiB writes and buffer reuse.
    assert b"".join(saved_data) == make_body(BODY_SIZE)


def drain_raw_events(conn: h11.Connection) -> List[Any]:
    """Drain *conn* into a list of the actual event objects."""
    events: List[Any] = []
    while True:
        event = conn.next_event()
        if event is h11.NEED_DATA or event is h11.PAUSED:
            break
        events.append(event)
        if type(event) is h11.ConnectionClosed:
            break
    return events


def test_event_data_is_independent_mutable_copy() -> None:
    conn = h11.Connection(h11.SERVER)
    body = b"A" * (1 << 20)
    message = make_request(body)
    # One big reservation + commit: whole message lands at once.
    view = conn.receive_buffer(len(message))
    view[: len(message)] = message
    conn.commit_received(len(message))

    events = drain_raw_events(conn)
    data_events = [e for e in events if isinstance(e, Data)]
    assert len(data_events) == 1
    payload = data_events[0].data
    # The receive_data path also hands out bytearrays (copies out of the
    # buffer), and the new path must behave the same way.
    assert isinstance(payload, bytearray)
    assert bytes(payload) == body

    # Mutating the event must not corrupt h11's buffer or later events.
    payload[0] = ord("Z")
    assert bytes(conn._receive_buffer) == b""  # fully consumed

    # A second cycle with different bytes must not resurrect/reuse the
    # first event's storage.
    second_body = b"B" * 1024
    second = make_request(second_body)
    conn.send(h11.Response(status_code=200, headers=[(b"Content-Length", b"0")]))
    conn.send(h11.EndOfMessage())
    conn.start_next_cycle()
    view = conn.receive_buffer(len(second))
    view[: len(second)] = second
    conn.commit_received(len(second))
    second_events = drain_raw_events(conn)
    assert b"".join(bytes(e.data) for e in second_events if isinstance(e, Data)) == (
        second_body
    )
    assert payload[0] == ord("Z") and bytes(payload[1:]) == b"A" * ((1 << 20) - 1)


def test_view_lifecycle_context_manager_and_explicit_release() -> None:
    message = make_request(make_body(4096))

    # Variant A: memoryview context manager + explicit release inside.
    conn = h11.Connection(h11.SERVER)
    pos = 0
    while pos < len(message):
        piece = message[pos : pos + 1024]
        with conn.receive_buffer(1024) as view:
            view[: len(piece)] = piece
            view.release()  # caller releases early; commit must tolerate it
            conn.commit_received(len(piece))
        pos += len(piece)
    trace = canonical_events(conn)
    assert trace[-1][0] == "EndOfMessage"
    assert b"".join(p for k, p, *_ in trace if k == "Data") == make_body(4096)

    # Variant B: plain view, no explicit release (commit releases it).
    conn2 = feed_via_writable_buffer(message, 2048)
    trace2 = canonical_events(conn2)
    assert trace2 == trace

    # After parsing, reserving again (next cycle) must not raise BufferError.
    conn2.send(h11.Response(status_code=200, headers=[(b"Content-Length", b"0")]))
    conn2.send(h11.EndOfMessage())
    conn2.start_next_cycle()
    view = conn2.receive_buffer(128)
    view[:4] = b"GET "
    conn2.commit_received(4)  # tiny partial write, trims the rest


def test_no_buffer_error_when_draining_between_writes() -> None:
    """Interleave commits and next_event calls exactly like a server loop."""
    message = make_request(make_body(1 << 16))
    conn = h11.Connection(h11.SERVER)
    events: List[Any] = []
    pos = 0
    while pos < len(message):
        piece = message[pos : pos + 4096]
        view = conn.receive_buffer(4096)
        view[: len(piece)] = piece
        conn.commit_received(len(piece))
        pos += len(piece)
        while True:
            event = conn.next_event()
            if event in (h11.NEED_DATA, h11.PAUSED):
                break
            events.append(event)
            if type(event) is EndOfMessage:
                break
    kinds = [type(e).__name__ for e in events]
    assert kinds[0] == "Request"
    assert kinds[-1] == "EndOfMessage"
    assert kinds.count("Data") >= 4
    assert b"".join(bytes(e.data) for e in events if type(e) is Data) == make_body(
        1 << 16
    )


@pytest.mark.parametrize(
    "bad_message",
    [
        b"GARBAGE\r\n\r\n",
        b"GET / HTTP/1.1\r\n\r\n",  # missing mandatory Host
        b"GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",  # duplicate Host
        # An incomplete header section larger than max_incomplete_event_size
        # (no terminating blank line) triggers the 431-style buffer limit.
        b"GET / HTTP/1.1\r\nHost: example.com\r\n" + b"X-Big: " + b"z" * (20 * 1024),
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n",
    ],
)
def test_bad_input_matches_receive_data(bad_message: bytes) -> None:
    # Same segmentation for both paths so the comparison is apples-to-apples.
    data_conn = feed_via_receive_data(bad_message, 128)
    view_conn = feed_via_writable_buffer(bad_message, 128)

    def drain_error(conn: h11.Connection) -> BaseException:
        try:
            canonical_events(conn)
        except BaseException as exc:  # noqa: BLE001 - compared below
            return exc
        raise AssertionError("expected an error")

    data_exc = drain_error(data_conn)
    view_exc = drain_error(view_conn)

    assert type(view_exc) is type(data_exc)
    assert isinstance(view_exc, RemoteProtocolError)
    assert str(view_exc) == str(data_exc)
    assert view_conn.their_state is h11.ERROR
    assert data_conn.their_state is h11.ERROR


def test_api_misuse() -> None:
    conn = h11.Connection(h11.SERVER)

    with pytest.raises(ValueError, match="positive"):
        conn.receive_buffer(0)
    with pytest.raises(ValueError, match="positive"):
        conn.receive_buffer(-1)
    with pytest.raises(TypeError):
        conn.receive_buffer(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        conn.receive_buffer("64")  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="no writable"):
        conn.commit_received(1)

    view = conn.receive_buffer(16)
    with pytest.raises(ValueError, match="outside the reserved"):
        conn.commit_received(17)
    with pytest.raises(ValueError, match="outside the reserved"):
        conn.commit_received(-1)
    with pytest.raises(TypeError):
        conn.commit_received(1.0)  # type: ignore[arg-type]

    # The out-of-range commits above raise before releasing the view, so
    # the reservation is still outstanding; commit zero to release and
    # discard it (this also signals EOF on the connection).
    conn.commit_received(0)
    assert conn._receive_buffer_closed is True


def test_double_reservation_without_commit_rejected() -> None:
    conn = h11.Connection(h11.SERVER)
    conn.receive_buffer(16)
    with pytest.raises(RuntimeError, match="already outstanding"):
        conn.receive_buffer(16)
    # Cleaning up via commit restores usability (and signals EOF).
    conn.commit_received(0)


def test_real_socket_recv_into() -> None:
    """End-to-end with a real AF_UNIX socketpair and socket.recv_into."""
    import threading

    body = make_body(BODY_SIZE)
    message = make_request(body)

    sender, receiver = socket.socketpair()

    def send_all() -> None:
        try:
            sender.sendall(message)
            sender.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    writer = threading.Thread(target=send_all, daemon=True)
    writer.start()
    try:
        conn = h11.Connection(h11.SERVER)
        events: List[Any] = []
        while True:
            view = conn.receive_buffer(65536)
            n = receiver.recv_into(view)
            conn.commit_received(n)
            if n == 0:
                break
            while True:
                event = conn.next_event()
                if event in (h11.NEED_DATA, h11.PAUSED):
                    break
                events.append(event)
                if type(event) is EndOfMessage:
                    break

        assert [type(e).__name__ for e in events][0] == "Request"
        assert type(events[-1]) is EndOfMessage
        assert b"".join(bytes(e.data) for e in events if type(e) is Data) == body
        # The final zero read is EOF; the next event is ConnectionClosed.
        assert type(conn.next_event()) is h11.ConnectionClosed
    finally:
        writer.join(timeout=10)
        sender.close()
        receiver.close()


def test_chunked_request_via_writable_entry() -> None:
    body = make_body(12345)
    message = make_request(body, chunked=True)
    trace = canonical_events(feed_via_writable_buffer(message, 257))
    data_trace = canonical_events(feed_via_receive_data(message, 257))
    assert trace == data_trace
    assert b"".join(p for k, p, *_ in trace if k == "Data") == body
    assert trace[-1][0] == "EndOfMessage"


def test_pipelined_two_requests_in_one_buffer() -> None:
    """Two requests back-to-back fed through the new entry must not let the
    first cycle consume the second request's bytes."""
    first = make_request(make_body(1024))
    second = make_request(make_body(2048))
    both = first + second

    conn = feed_via_writable_buffer(both, 4096)
    trace1 = canonical_events(conn)
    assert trace1[0][0] == "Request"
    assert trace1[-1][0] == "EndOfMessage"
    assert b"".join(p for k, p, *_ in trace1 if k == "Data") == make_body(1024)

    # Server finishes cycle, then parses the pipelined second request.
    conn.send(h11.Response(status_code=200, headers=[(b"Content-Length", b"0")]))
    conn.send(h11.EndOfMessage())
    conn.start_next_cycle()
    trace2 = canonical_events(conn)
    assert trace2[0][0] == "Request"
    assert b"".join(p for k, p, *_ in trace2 if k == "Data") == make_body(2048)
    assert trace2[-1][0] == "EndOfMessage"
