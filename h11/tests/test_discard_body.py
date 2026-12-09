"""Tests for ``Connection.discard_body()``.

The receive-side discard entry point parses and frames the current message
body in full, but suppresses its ``Data`` events. These tests cover the
scenarios from the feature requirements:

- Content-Length, chunked (with trailers) and EOF-delimited framing all
  advance completely while discard is armed; only ``EndOfMessage`` (with
  legal trailers) is delivered.
- Short reads, truncation and bad chunk footers keep the original error
  semantics, with error messages identical to ordinary event mode.
- Discard is scoped to one message: normal event delivery resumes at the
  end of the message and the next cycle on the same connection is
  unaffected.
"""

from typing import List

import pytest

from .._connection import Connection, NEED_DATA, PAUSED
from .._events import ConnectionClosed, Data, EndOfMessage, Request, Response
from .._state import CLIENT, DONE, ERROR, SERVER
from .._util import LocalProtocolError, RemoteProtocolError
from .helpers import get_all_events

CL5_REQUEST = (
    b"POST / HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Content-Length: 5\r\n"
    b"\r\n"
    b"abcde"
)

CL5_HEADERS_ONLY = (
    b"POST / HTTP/1.1\r\n" b"Host: example.com\r\n" b"Content-Length: 5\r\n" b"\r\n"
)

CHUNKED_HEADERS_ONLY = (
    b"POST /chunk HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Transfer-Encoding: chunked\r\n"
    b"\r\n"
)

# Chunks b"ab" (size 2) and b"cde" (size 3), the terminating zero chunk,
# and a legal X-Check trailer field.
CHUNKED_AB_CDE_XCHECK = (
    CHUNKED_HEADERS_ONLY
    + b"2\r\nab\r\n"
    + b"3\r\ncde\r\n"
    + b"0\r\n"
    + b"X-Check: abc123\r\n"
    + b"\r\n"
)

# Malformed chunk terminators, mirroring the cases in test_io.py.
BAD_FOOTER_BODIES: List[bytes] = [
    b"3\r\nxxx__1a\r\n",  # footer bytes are "__" instead of CRLF
    b"3\r\nxxx\r_1a\r\n",  # second footer byte is wrong
    b"3\r\nxxx_\n1a\r\n",  # first footer byte is wrong
]

TRUNCATED_CL_HEADERS = (
    b"POST / HTTP/1.1\r\n" b"Host: example.com\r\n" b"Content-Length: 100\r\n" b"\r\n"
)

TRUNCATED_CHUNKED_HEADERS = (
    b"POST / HTTP/1.1\r\n"
    b"Host: example.com\r\n"
    b"Transfer-Encoding: chunked\r\n"
    b"\r\n"
)


def _cl5_request() -> Request:
    return Request(
        method=b"POST",
        target=b"/",
        headers=[(b"Host", b"example.com"), (b"Content-Length", b"5")],
    )


def test_content_length_body_is_delivered_in_normal_mode() -> None:
    # Requirement 3, first half: the ordinary event path delivers the
    # Content-Length: 5 body abcde verbatim as Data events.
    c = Connection(SERVER)
    c.receive_data(CL5_REQUEST)

    assert c.next_event() == _cl5_request()

    data_event = c.next_event()
    assert isinstance(data_event, Data)
    assert bytes(data_event.data) == b"abcde"

    assert c.next_event() == EndOfMessage()
    assert c.next_event() is NEED_DATA
    assert c._discard_body is False


def test_discard_content_length_delivers_only_end_of_message() -> None:
    # Requirement 1 & 3: with discard armed after the Request, the fully
    # buffered abcde is framed and consumed, but only EndOfMessage escapes.
    c = Connection(SERVER)
    c.receive_data(CL5_REQUEST)

    assert type(c.next_event()) is Request
    c.discard_body()
    assert c._discard_body is True

    assert get_all_events(c) == [EndOfMessage()]

    # The mode is automatically cleared when the message ends.
    assert c._discard_body is False
    assert c.their_state is DONE
    assert c.trailing_data == (b"", False)
    assert c.next_event() is NEED_DATA


def test_discard_content_length_with_short_reads() -> None:
    # The body arrives in several small reads; framing still advances and
    # only EndOfMessage is delivered once the five bytes are complete.
    c = Connection(SERVER)
    c.receive_data(CL5_HEADERS_ONLY + b"ab")
    assert type(c.next_event()) is Request

    c.discard_body()
    # The partial Data(b"ab") is swallowed; the reader needs more data.
    assert c.next_event() is NEED_DATA
    assert c._discard_body is True

    c.receive_data(b"c")
    assert c.next_event() is NEED_DATA
    assert c._discard_body is True

    c.receive_data(b"de")
    event = c.next_event()
    assert type(event) is EndOfMessage
    assert event.headers == []
    assert c._discard_body is False
    assert c.trailing_data == (b"", False)


def test_discard_content_length_one_byte_at_a_time() -> None:
    c = Connection(SERVER)
    c.receive_data(CL5_HEADERS_ONLY)
    assert type(c.next_event()) is Request
    c.discard_body()

    delivered: List[object] = []
    for byte in b"abcde":
        c.receive_data(bytes([byte]))
        while True:
            event = c.next_event()
            if event in (NEED_DATA, PAUSED):
                break
            delivered.append(event)

    assert delivered == [EndOfMessage()]
    assert c._discard_body is False


def test_chunked_ab_cde_with_trailer_in_normal_mode() -> None:
    # Requirement 3, second half (baseline): chunked ab+cde plus the
    # X-Check trailer is delivered as Data events followed by EndOfMessage
    # carrying the trailer.
    c = Connection(SERVER)
    c.receive_data(CHUNKED_AB_CDE_XCHECK)

    assert c.next_event() == Request(
        method=b"POST",
        target=b"/chunk",
        headers=[
            (b"Host", b"example.com"),
            (b"Transfer-Encoding", b"chunked"),
        ],
    )
    assert c.next_event() == Data(data=b"ab", chunk_start=True, chunk_end=True)
    assert c.next_event() == Data(data=b"cde", chunk_start=True, chunk_end=True)
    assert c.next_event() == EndOfMessage(headers=[("X-Check", "abc123")])
    assert c.next_event() is NEED_DATA


def test_discard_chunked_skips_data_but_keeps_trailer() -> None:
    # Requirement 1 & 3: discard suppresses the chunk Data events but the
    # frame parser still validates chunk footers and extracts the trailer.
    c = Connection(SERVER)
    c.receive_data(CHUNKED_AB_CDE_XCHECK)

    assert type(c.next_event()) is Request
    c.discard_body()

    assert get_all_events(c) == [EndOfMessage(headers=[("X-Check", "abc123")])]
    assert c._discard_body is False
    assert c.trailing_data == (b"", False)


def test_discard_chunked_fragmented_keeps_trailer() -> None:
    c = Connection(SERVER)
    c.receive_data(CHUNKED_HEADERS_ONLY)
    assert type(c.next_event()) is Request
    c.discard_body()

    pieces = [
        b"2\r\nab\r\n",
        b"3\r\ncde\r\n",
        b"0\r\nX-Check: yes\r\n\r\n",
    ]
    results = []
    for piece in pieces:
        c.receive_data(piece)
        results.append(c.next_event())

    assert results[:2] == [NEED_DATA, NEED_DATA]
    end = results[-1]
    assert type(end) is EndOfMessage
    assert end.headers == [(b"x-check", b"yes")]
    assert c._discard_body is False


@pytest.mark.parametrize("bad_body", BAD_FOOTER_BODIES)
def test_discard_bad_chunk_footer_uses_original_error(bad_body: bytes) -> None:
    # Requirement 2 & 3: a bad chunk separator is rejected with the same
    # error type and message in discard mode as in ordinary event mode.
    wire = CHUNKED_HEADERS_ONLY + bad_body

    discarded = Connection(SERVER)
    discarded.receive_data(wire)
    assert type(discarded.next_event()) is Request
    discarded.discard_body()
    with pytest.raises(RemoteProtocolError, match="malformed chunk footer") as exc:
        discarded.next_event()
    assert discarded.their_state is ERROR

    normal = Connection(SERVER)
    normal.receive_data(wire)
    normal.next_event()  # Request
    normal.next_event()  # the chunk's Data event, before the bad footer
    with pytest.raises(
        RemoteProtocolError, match="malformed chunk footer"
    ) as normal_exc:
        normal.next_event()
    assert normal.their_state is ERROR

    assert str(exc.value) == str(normal_exc.value)


def _truncated_content_length_message(discard: bool) -> str:
    c = Connection(SERVER)
    c.receive_data(TRUNCATED_CL_HEADERS + b"12345")
    c.next_event()  # Request
    if discard:
        c.discard_body()
        assert c.next_event() is NEED_DATA  # swallowed Data(b"12345")
    else:
        assert c.next_event() == Data(data=b"12345")
    c.receive_data(b"")  # peer closed without sending the promised 100 bytes
    with pytest.raises(RemoteProtocolError) as exc_info:
        c.next_event()
    return str(exc_info.value)


def test_discard_content_length_truncation_matches_normal_error() -> None:
    # Requirement 2: truncation / short read at EOF follows the original
    # ContentLengthReader.read_eof() error semantics.
    normal_message = _truncated_content_length_message(discard=False)
    discard_message = _truncated_content_length_message(discard=True)

    assert "received 5 bytes" in discard_message
    assert "expected 100" in discard_message
    assert discard_message == normal_message


def _truncated_chunked_message(discard: bool) -> str:
    c = Connection(SERVER)
    c.receive_data(TRUNCATED_CHUNKED_HEADERS + b"8\r\n012345")
    c.next_event()  # Request
    if discard:
        c.discard_body()
        assert c.next_event() is NEED_DATA  # swallowed partial Data
    else:
        assert c.next_event() == Data(data=b"012345", chunk_start=True, chunk_end=False)
    c.receive_data(b"")  # EOF in the middle of a chunk
    with pytest.raises(RemoteProtocolError) as exc_info:
        c.next_event()
    return str(exc_info.value)


def test_discard_chunked_truncation_matches_normal_error() -> None:
    # Requirement 2: a truncated chunked body at EOF keeps the original
    # ChunkedReader.read_eof() error semantics.
    normal_message = _truncated_chunked_message(discard=False)
    discard_message = _truncated_chunked_message(discard=True)

    assert "incomplete chunked read" in discard_message
    assert discard_message == normal_message


def test_discard_eof_delimited_response_body() -> None:
    # Requirement 1: EOF-delimited framing (HTTP/1.0 response without
    # Content-Length/Transfer-Encoding) also advances fully and delivers
    # EndOfMessage when the connection closes.
    c = Connection(CLIENT)
    c.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())

    c.receive_data(b"HTTP/1.0 200 OK\r\n\r\nabcde")
    response = c.next_event()
    assert type(response) is Response
    assert response.status_code == 200
    assert response.http_version == b"1.0"

    c.discard_body()
    # The buffered Data(b"abcde") is swallowed; the parser waits for EOF.
    assert c.next_event() is NEED_DATA

    c.receive_data(b"")
    assert type(c.next_event()) is EndOfMessage
    assert type(c.next_event()) is ConnectionClosed
    assert c._discard_body is False


def test_discard_eof_delimited_body_all_at_once() -> None:
    c = Connection(CLIENT)
    c.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())

    c.receive_data(b"HTTP/1.0 200 OK\r\n\r\nabcde")
    c.receive_data(b"")  # body and EOF are already buffered
    assert type(c.next_event()) is Response

    c.discard_body()
    assert type(c.next_event()) is EndOfMessage
    assert type(c.next_event()) is ConnectionClosed
    assert c._discard_body is False


def test_discard_content_length_response_on_client() -> None:
    # The entry point works on the receive side for both roles: a client
    # discarding a Content-Length response body still gets EndOfMessage.
    c = Connection(CLIENT)
    c.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())

    c.receive_data(b"HTTP/1.1 200 OK\r\n" b"Content-Length: 5\r\n" b"\r\n" b"abcde")
    assert type(c.next_event()) is Response
    c.discard_body()
    assert get_all_events(c) == [EndOfMessage()]
    assert c._discard_body is False


def test_discard_body_rejected_outside_body_state() -> None:
    # Before the headers have been parsed there is no body to discard.
    server = Connection(SERVER)
    with pytest.raises(LocalProtocolError):
        server.discard_body()
    assert server.their_state is not DONE

    # A bodyless HTTP/1.1 GET completes immediately after the Request...
    server.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
    assert type(server.next_event()) is Request
    assert type(server.next_event()) is EndOfMessage
    # ...so arming discard after the message ended is a local usage error,
    # and must not put the connection into ERROR state.
    with pytest.raises(LocalProtocolError):
        server.discard_body()
    assert server.their_state is DONE

    # Same rule on the client role before a response arrives.
    client = Connection(CLIENT)
    with pytest.raises(LocalProtocolError):
        client.discard_body()


def test_discard_state_does_not_carry_into_next_cycle() -> None:
    # Requirement 2 & 3 ("下一轮原测试"): cycle 1 discards a chunked
    # request with an X-Check trailer; after the cycle is reset, cycle 2
    # runs the original Content-Length: 5 / abcde scenario with ordinary
    # Data delivery.
    c = Connection(SERVER)

    c.receive_data(CHUNKED_AB_CDE_XCHECK)
    assert type(c.next_event()) is Request
    c.discard_body()
    assert c.next_event() == EndOfMessage(headers=[("X-Check", "abc123")])
    assert c._discard_body is False

    # Finish our side of the cycle so start_next_cycle() is legal.
    c.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    c.send(EndOfMessage())
    assert c.states == {CLIENT: DONE, SERVER: DONE}
    c.start_next_cycle()
    assert c._discard_body is False

    c.receive_data(CL5_REQUEST)
    assert c.next_event() == _cl5_request()
    data_event = c.next_event()
    assert isinstance(data_event, Data)
    assert bytes(data_event.data) == b"abcde"
    assert c.next_event() == EndOfMessage()
    assert c._discard_body is False


def test_discard_then_pipelined_request_is_parsed_normally() -> None:
    # A discarded message followed immediately by a pipelined request: the
    # discarded framing consumes exactly its own bytes, the second request
    # stays buffered, and after the cycle reset it is delivered normally.
    c = Connection(SERVER)
    c.receive_data(CHUNKED_AB_CDE_XCHECK + CL5_REQUEST)

    assert c.next_event() == Request(
        method=b"POST",
        target=b"/chunk",
        headers=[
            (b"Host", b"example.com"),
            (b"Transfer-Encoding", b"chunked"),
        ],
    )
    c.discard_body()
    end = c.next_event()
    assert type(end) is EndOfMessage
    assert end.headers == [(b"x-check", b"abc123")]

    # The pipelined second request is untouched in the receive buffer, and
    # h11 pauses rather than parsing it before the cycle is reset.
    assert c.trailing_data == (CL5_REQUEST, False)
    assert c.next_event() is PAUSED

    c.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    c.send(EndOfMessage())
    c.start_next_cycle()

    assert get_all_events(c) == [
        _cl5_request(),
        Data(data=b"abcde"),
        EndOfMessage(),
    ]
    assert c._discard_body is False
