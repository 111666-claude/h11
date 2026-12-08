"""Tests for preserving chunk extensions on ``Data`` events.

The wire-level feature is that ``ChunkedReader`` hands the raw extension bytes
of each chunk header to the first ``Data`` event emitted for that chunk via
``Data.chunk_ext``. The extension must survive arbitrary splitting of the
incoming byte stream and appear exactly once per chunk.
"""

from typing import List

import pytest

from .._connection import Connection, NEED_DATA
from .._events import Data, EndOfMessage, Request, Response
from .._readers import ChunkedReader
from .._receivebuffer import ReceiveBuffer
from .._state import CLIENT, SERVER
from .._util import LocalProtocolError, RemoteProtocolError

# The fixed acceptance vector from the task specification:
#   3;sig=abc CRLF foo CRLF 0 CRLF CRLF
VECTOR = b"3;sig=abc\r\nfoo\r\n0\r\n\r\n"


def make_buffer(data: bytes = b"") -> ReceiveBuffer:
    buf = ReceiveBuffer()
    if data:
        buf += data
    return buf


def run_reader(reader: ChunkedReader, buf: ReceiveBuffer) -> List[object]:
    events: List[object] = []
    while True:
        event = reader(buf)
        if event is None:
            return events
        events.append(event)
        if type(event) is EndOfMessage:
            return events


def feed_byte_by_byte(data: bytes) -> List[object]:
    """Feed *data* one byte at a time, draining the reader after each byte."""
    reader = ChunkedReader()
    buf = ReceiveBuffer()
    events: List[object] = []
    for i in range(len(data)):
        events.extend(run_reader(reader, buf))
        buf += data[i : i + 1]
    events.extend(run_reader(reader, buf))
    return events


def data_events(events: List[object]) -> List[Data]:
    return [event for event in events if isinstance(event, Data)]


def test_chunk_extension_fixed_vector_one_shot() -> None:
    buf = make_buffer(VECTOR)
    events = run_reader(ChunkedReader(), buf)

    assert events == [
        Data(
            data=b"foo",
            chunk_start=True,
            chunk_end=True,
            chunk_ext=b"sig=abc",
        ),
        EndOfMessage(),
    ]
    first = data_events(events)[0]
    assert first.chunk_ext == b"sig=abc"
    assert type(first.chunk_ext) is bytes
    # Everything was consumed.
    assert bytes(buf) == b""


def test_chunk_extension_byte_by_byte_matches_one_shot() -> None:
    one_shot = run_reader(ChunkedReader(), make_buffer(VECTOR))
    fragmented = feed_byte_by_byte(VECTOR)

    one_shot_data = data_events(one_shot)
    fragmented_data = data_events(fragmented)

    # The reassembled body is identical.
    assert b"".join(bytes(event.data) for event in fragmented_data) == b"foo"
    assert b"".join(bytes(event.data) for event in one_shot_data) == b"foo"

    # The extension is reported exactly once, on the chunk's first segment;
    # the two later payload segments carry an explicit empty value.
    assert [event.chunk_ext for event in fragmented_data] == [
        b"sig=abc",
        b"",
        b"",
    ]
    assert fragmented_data[0].chunk_start is True
    assert fragmented_data[0].chunk_end is False
    assert fragmented_data[1].chunk_start is False
    assert fragmented_data[1].chunk_end is False
    assert fragmented_data[2].chunk_start is False
    assert fragmented_data[2].chunk_end is True
    assert [event.chunk_ext for event in fragmented_data if event.chunk_ext] == [
        b"sig=abc"
    ]

    # Both deliveries reach the same terminating event.
    assert type(fragmented[-1]) is EndOfMessage
    assert type(one_shot[-1]) is EndOfMessage


@pytest.mark.parametrize("cut", range(1, len(VECTOR)))
def test_chunk_extension_every_two_part_split(cut: int) -> None:
    reader = ChunkedReader()
    buf = ReceiveBuffer()
    events: List[object] = []
    buf += VECTOR[:cut]
    events.extend(run_reader(reader, buf))
    buf += VECTOR[cut:]
    events.extend(run_reader(reader, buf))

    chunks = data_events(events)
    assert b"".join(bytes(event.data) for event in chunks) == b"foo"
    assert [event.chunk_ext for event in chunks if event.chunk_ext] == [b"sig=abc"]
    # The extension always rides on the first emitted Data event.
    assert chunks[0].chunk_ext == b"sig=abc"


@pytest.mark.parametrize("step", [1, 2, 3, 5, 7, 13])
def test_chunk_extension_arbitrary_chunk_sizes(step: int) -> None:
    # Two chunks, each with its own extension and payloads long enough to be
    # split into several Data events under the chosen feeding granularity.
    data = (
        b"3;sig=abc\r\nfoo\r\n"
        b'4;name="v alue"\r\nbarz\r\n'
        b"0\r\nTrailer: yes\r\n\r\n"
    )
    reader = ChunkedReader()
    buf = ReceiveBuffer()
    events: List[object] = []
    for i in range(0, len(data), step):
        buf += data[i : i + step]
        events.extend(run_reader(reader, buf))
    events.extend(run_reader(reader, buf))

    chunks = data_events(events)
    assert b"".join(bytes(event.data) for event in chunks) == b"foobarz"

    ext_events = [event for event in chunks if event.chunk_ext]
    assert [event.chunk_ext for event in ext_events] == [
        b"sig=abc",
        b'name="v alue"',
    ]
    # Each extension is on its chunk's start event and appears only once.
    assert all(event.chunk_start for event in ext_events)
    assert len(ext_events) == 2
    # Every non-first segment has an explicit empty extension.
    assert all(event.chunk_ext == b"" for event in chunks if not event.chunk_start)
    assert events[-1] == EndOfMessage(headers=[("Trailer", "yes")])


def test_extensionless_chunks_have_explicit_empty_ext() -> None:
    data = b"5\r\n01234\r\n10\r\n0123456789abcdef\r\n0\r\n\r\n"

    one_shot = data_events(run_reader(ChunkedReader(), make_buffer(data)))
    assert [event.chunk_ext for event in one_shot] == [b"", b""]
    assert all(event.chunk_start and event.chunk_end for event in one_shot)

    fragmented = data_events(feed_byte_by_byte(data))
    assert all(event.chunk_ext == b"" for event in fragmented)
    assert b"".join(bytes(event.data) for event in fragmented) == (
        b"012340123456789abcdef"
    )


def test_legal_chunk_extensions_keep_parsing() -> None:
    # The historical "we discard chunk extensions" test vector: whitespace
    # after the semicolon and a quoted value plus several extensions on the
    # zero-length terminating chunk must all keep parsing.
    data = (
        b"5; hello=there\r\n"
        b"xxxxx\r\n" + b'0; random="junk"; some=more; canbe=lonnnnngg\r\n\r\n'
    )
    events = run_reader(ChunkedReader(), make_buffer(data))
    assert events[0] == Data(
        data=b"xxxxx",
        chunk_start=True,
        chunk_end=True,
        chunk_ext=b" hello=there",
    )
    assert events[-1] == EndOfMessage()

    # RFC-style extension forms: bare name, token value, quoted string
    # (including obs-text inside the quoted value), and several elements.
    for header_ext, expected in [
        (b";foo", b"foo"),
        (b";foo=bar", b"foo=bar"),
        (b';foo="bar baz"', b'foo="bar baz"'),
        (b';foo="\xff"', b'foo="\xff"'),
        (b";a=1;b=2", b"a=1;b=2"),
    ]:
        vector = b"1" + header_ext + b"\r\nx\r\n0\r\n\r\n"
        events = run_reader(ChunkedReader(), make_buffer(vector))
        first = data_events(events)[0]
        assert first.data == b"x"
        assert first.chunk_ext == expected, (header_ext, first.chunk_ext)


@pytest.mark.parametrize(
    "bad_header",
    [
        b"3;sig=\x00abc\r\n",  # NUL in an extension value
        b"3;sig=ab\x01c\r\n",  # control character in an extension
        b"3;bad name\r\n",  # unquoted whitespace inside an extension
        b"3;sig=abc \x00\r\n",  # trailing garbage / NUL before CRLF
        b"3;sig=\xff\r\n",  # obs-text outside a quoted extension value
    ],
)
def test_illegal_chunk_extension_raises(bad_header: bytes) -> None:
    data = bad_header + b"foo\r\n0\r\n\r\n"
    reader = ChunkedReader()
    buf = make_buffer(data)
    with pytest.raises(LocalProtocolError):
        run_reader(reader, buf)

    # The same malformed header is rejected when dribbled in one byte at a
    # time (the error surfaces once the complete header line is parsed).
    reader = ChunkedReader()
    buf = ReceiveBuffer()
    with pytest.raises(LocalProtocolError):
        for i in range(len(data)):
            buf += data[i : i + 1]
            run_reader(reader, buf)


def test_illegal_chunk_size_still_raises() -> None:
    for data in [b"9" * 100 + b"\r\nxxx", b"10\x00\r\nxxx"]:
        reader = ChunkedReader()
        with pytest.raises(LocalProtocolError):
            run_reader(reader, make_buffer(data))


def test_terminating_chunk_extension_and_trailers() -> None:
    # Extension on the 0-length chunk is parsed/validated but no Data event
    # is emitted for it; trailers still decode as before.
    data = b'0; sig="done"\r\nSome: header\r\n\r\n'
    events = run_reader(ChunkedReader(), make_buffer(data))
    assert events == [EndOfMessage(headers=[("Some", "header")])]

    # Terminator extension followed immediately by the blank trailer line.
    events = run_reader(ChunkedReader(), make_buffer(b"0;x=1\r\n\r\n"))
    assert events == [EndOfMessage()]


def test_data_chunk_ext_default_and_constructor_compatibility() -> None:
    # The new field defaults to an explicit empty byte string and can be
    # passed positionally after the legacy chunk markers.
    assert Data(data=b"asdf").chunk_ext == b""
    assert Data(b"asdf", True, False).chunk_ext == b""
    d = Data(b"asdf", True, True, b"sig=abc")
    assert (d.data, d.chunk_start, d.chunk_end, d.chunk_ext) == (
        b"asdf",
        True,
        True,
        b"sig=abc",
    )
    # Old-style events compare equal to extension-less received events.
    assert Data(data=b"x", chunk_start=True, chunk_end=True) == Data(
        data=b"x", chunk_start=True, chunk_end=True, chunk_ext=b""
    )


def test_sending_interface_ignores_chunk_ext() -> None:
    # chunk_ext is receive-only metadata: the chunked writer must keep emitting
    # the classic framing and must not encode the extension.
    conn = Connection(CLIENT)
    conn.send(
        Request(
            method="POST",
            target="/",
            headers=[("Host", "example.com"), ("Transfer-Encoding", "chunked")],
        )
    )
    wire = conn.send(
        Data(data=b"foo", chunk_start=True, chunk_end=True, chunk_ext=b"sig=abc")
    )
    assert wire == b"3\r\nfoo\r\n"
    assert conn.send(EndOfMessage()) == b"0\r\n\r\n"

    # A Data event built without the field still sends identically.
    conn = Connection(CLIENT)
    conn.send(
        Request(
            method="POST",
            target="/",
            headers=[("Host", "example.com"), ("Transfer-Encoding", "chunked")],
        )
    )
    assert conn.send(Data(data=b"foo")) == b"3\r\nfoo\r\n"


def test_connection_server_role_end_to_end_one_shot_and_fragmented() -> None:
    request = (
        b"POST / HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"\r\n"
    )

    # One-shot.
    conn = Connection(SERVER)
    conn.receive_data(request + VECTOR)
    request_event = conn.next_event()
    assert type(request_event) is Request
    assert conn.next_event() == Data(
        data=b"foo", chunk_start=True, chunk_end=True, chunk_ext=b"sig=abc"
    )
    assert conn.next_event() == EndOfMessage()
    assert conn.next_event() is NEED_DATA

    # Byte-by-byte through the Connection API.
    conn = Connection(SERVER)
    conn.receive_data(request)
    assert type(conn.next_event()) is Request
    assert conn.next_event() is NEED_DATA
    received: List[Data] = []
    for i in range(len(VECTOR)):
        conn.receive_data(VECTOR[i : i + 1])
        while True:
            event = conn.next_event()
            if event is NEED_DATA:
                break
            if isinstance(event, Data):
                received.append(event)
            if isinstance(event, EndOfMessage):
                break
    assert b"".join(bytes(event.data) for event in received) == b"foo"
    assert [event.chunk_ext for event in received] == [b"sig=abc", b"", b""]


def test_connection_client_role_receives_extended_chunked_response() -> None:
    conn = Connection(CLIENT)
    conn.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    conn.send(EndOfMessage())

    conn.receive_data(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" + VECTOR)
    response = conn.next_event()
    assert type(response) is Response
    assert conn.next_event() == Data(
        data=b"foo", chunk_start=True, chunk_end=True, chunk_ext=b"sig=abc"
    )
    assert conn.next_event() == EndOfMessage()


def test_connection_bad_extension_becomes_remote_protocol_error() -> None:
    request = (
        b"POST / HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"\r\n"
    )
    conn = Connection(SERVER)
    conn.receive_data(request + b"3;sig=\x00abc\r\nfoo\r\n0\r\n\r\n")
    assert type(conn.next_event()) is Request
    with pytest.raises(RemoteProtocolError):
        conn.next_event()
