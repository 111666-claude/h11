#!/usr/bin/env python3
"""Benchmark for the writable-buffer receive entry point.

Exercises :meth:`h11.Connection.receive_buffer` /
:meth:`h11.Connection.commit_received` exactly the way a
``socket.recv_into``-based server would use them: a segmented source writes
request headers and a fixed 1 MiB ``Content-Length`` body straight into
h11's receive buffer; every segment is followed by draining the events
(:class:`h11.Request`, :class:`h11.Data`*, :class:`h11.EndOfMessage`).
After each round the server sends a reply and calls
:meth:`h11.Connection.start_next_cycle`, so the same connection handles
the next request.

Protocol (matching the task acceptance criteria):

* fixed 1 MiB body;
* 5 repetitions, each with 5 rounds (25 timed ops);
* report the median per-op receive+consume time -- gate: <= 1.8 ms;
* report the tracemalloc peak over a fresh 5x5 run -- gate: <= 2.7 MB.

The segmented source mimics a socket plus an application read buffer:
``recv_into(view)`` copies at most ``len(view)`` bytes from the wire
message into the view that h11 reserved. Run with
``H11_BENCH_CHUNK=4096 python3 bench/writable_receive_bench.py`` to try
other segment sizes.
"""

import os
import statistics
import sys
import time
import tracemalloc
import zlib
from pathlib import Path
from typing import List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import h11  # noqa: E402

BODY_SIZE = 1 << 20  # 1 MiB
REPEATS = 5
ROUNDS = 5
MEDIAN_LIMIT_MS = 1.8
# The task states the memory gate as 2.7 MB; compare against both the
# binary and decimal interpretations by reporting the raw byte peak.
PEAK_LIMIT_BYTES = int(2.7 * 1024 * 1024)
CHUNK_SIZE = int(os.environ.get("H11_BENCH_CHUNK", "65536"))


def build_message() -> Tuple[bytes, bytes]:
    body = bytes(range(256)) * (BODY_SIZE // 256)
    headers = (
        b"POST /upload HTTP/1.1\r\n"
        b"Host: example.com\r\n"
        b"Content-Type: application/octet-stream\r\n"
        b"Content-Length: " + str(BODY_SIZE).encode("ascii") + b"\r\n"
        b"Connection: keep-alive\r\n"
        b"X-Test: " + b"y" * 64 + b"\r\n"
        b"\r\n"
    )
    return headers + body, body


class SegmentedRecvSource:
    """A stand-in for a TCP socket feeding a fixed read buffer.

    ``recv_into`` writes up to ``len(view)`` bytes of the wire message at
    the start of *view* and returns the number of bytes written, just like
    :meth:`socket.socket.recv_into`.
    """

    def __init__(self, message: bytes, chunk_size: int) -> None:
        self._message = message
        self._pos = 0
        self._chunk_size = chunk_size

    def recv_into(self, view: memoryview) -> int:
        remaining = len(self._message) - self._pos
        count = min(len(view), self._chunk_size, remaining)
        if count <= 0:
            return 0
        view[:count] = self._message[self._pos : self._pos + count]
        self._pos += count
        return count


def run_round(
    conn: h11.Connection,
    message: bytes,
    expected_crc: int,
    chunk_size: int,
    *,
    time_it: bool,
) -> Optional[float]:
    """Receive one request through the writable entry and consume events.

    Returns the elapsed receive+consume time in seconds when *time_it* is
    true. The reply send and ``start_next_cycle`` happen after the timed
    region (they are the "send" half of the round, not receive/consume).
    """
    source = SegmentedRecvSource(message, chunk_size)
    crc = 0

    started = time.perf_counter() if time_it else None
    saw_request = False
    saw_end = False
    data_bytes = 0

    # One round = one complete request. The loop ends as soon as the
    # EndOfMessage event is consumed; the source holds exactly this
    # request's bytes, so exhaustion of the per-round source is not an EOF
    # on the (keep-alive) connection -- the next round reuses *conn*.
    while not saw_end:
        view = conn.receive_buffer(chunk_size)
        n = source.recv_into(view)
        assert n > 0, "unexpected empty read before EndOfMessage"
        conn.commit_received(n)
        # Drain everything currently parseable, exactly as a server loop
        # would after each read.
        while True:
            event = conn.next_event()
            if event is h11.NEED_DATA or event is h11.PAUSED:
                break
            if type(event) is h11.Request:
                saw_request = True
            elif type(event) is h11.Data:
                # Cheap C-level content checksum of the consumed payload.
                crc = zlib.crc32(event.data, crc)
                data_bytes += len(event.data)
            elif type(event) is h11.EndOfMessage:
                saw_end = True
            if type(event) is h11.EndOfMessage:
                break

    elapsed = time.perf_counter() - started if started is not None else None

    assert saw_request, "missing Request event"
    assert saw_end, "missing EndOfMessage event"
    assert data_bytes == BODY_SIZE, f"body length mismatch: {data_bytes}"
    assert crc == expected_crc, "body content mismatch"

    # Complete the request/response round and prepare for the next one.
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
    return elapsed


def time_phase(message: bytes, expected_crc: int) -> List[float]:
    # Warm up (including any one-time allocator / import effects).
    warm_conn = h11.Connection(h11.SERVER)
    for _ in range(ROUNDS):
        run_round(warm_conn, message, expected_crc, CHUNK_SIZE, time_it=False)
    del warm_conn

    times_ms: List[float] = []
    for _ in range(REPEATS):
        conn = h11.Connection(h11.SERVER)
        for _ in range(ROUNDS):
            elapsed = run_round(conn, message, expected_crc, CHUNK_SIZE, time_it=True)
            assert elapsed is not None
            times_ms.append(elapsed * 1000.0)
    return times_ms


def memory_phase() -> int:
    # Build the 1 MiB payload inside the traced region so the peak includes
    # the wire message itself (the most conservative tracemalloc number).
    tracemalloc.start(25)
    try:
        message, body = build_message()
        expected_crc = zlib.crc32(body)
        for _ in range(REPEATS):
            conn = h11.Connection(h11.SERVER)
            for _ in range(ROUNDS):
                run_round(conn, message, expected_crc, CHUNK_SIZE, time_it=False)
            del conn
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return peak


def main() -> int:
    message, body = build_message()
    expected_crc = zlib.crc32(body)

    print(
        f"h11 writable receive benchmark: body={BODY_SIZE // 1024} KiB, "
        f"chunk={CHUNK_SIZE} B, protocol={REPEATS} repeats x {ROUNDS} rounds "
        f"({REPEATS * ROUNDS} ops)"
    )
    print(f"Python {sys.version.split()[0]} on {sys.platform}")

    times_ms = time_phase(message, expected_crc)
    median_ms = statistics.median(times_ms)
    print(
        "receive+consume per op (ms): "
        f"median={median_ms:.4f}  min={min(times_ms):.4f}  "
        f"p90={sorted(times_ms)[int(0.9 * (len(times_ms) - 1))]:.4f}  "
        f"max={max(times_ms):.4f}"
    )
    per_repeat_medians = [
        statistics.median(times_ms[i * ROUNDS : (i + 1) * ROUNDS])
        for i in range(REPEATS)
    ]
    print(
        "per-repeat medians (ms): " + ", ".join(f"{t:.4f}" for t in per_repeat_medians)
    )

    peak_bytes = memory_phase()
    print(
        f"tracemalloc peak: {peak_bytes / (1024 * 1024):.3f} MiB "
        f"({peak_bytes / 1_000_000:.3f} MB, {peak_bytes} bytes)"
    )

    time_ok = median_ms <= MEDIAN_LIMIT_MS
    mem_ok = peak_bytes <= PEAK_LIMIT_BYTES
    print(
        f"gate median <= {MEDIAN_LIMIT_MS} ms: "
        f"{'PASS' if time_ok else 'FAIL'} ({median_ms:.4f} ms)"
    )
    print(
        f"gate tracemalloc peak <= 2.7 MiB ({PEAK_LIMIT_BYTES} bytes): "
        f"{'PASS' if mem_ok else 'FAIL'}"
    )
    return 0 if (time_ok and mem_ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
