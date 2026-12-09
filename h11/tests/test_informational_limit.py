"""Tests for the per-cycle cap on non-switching 1xx (informational) responses.

The budget is enforced inside the state machine, so the same counter logic
covers both sides of a connection:

* a client receiving too many 1xx responses sees ``RemoteProtocolError``
  from ``Connection.next_event``;
* a server sending too many 1xx responses sees ``LocalProtocolError``
  from ``Connection.send``.

The cap is inclusive (exactly ``max_informational_responses`` 1xx events
are allowed), the final response is not counted, a switching 101 follows
the normal protocol-switch path and is not counted, and the budget is
reset by ``start_next_cycle``.
"""

from typing import cast, Iterator, List, Optional, Tuple, Type, Union

import pytest

from .._connection import Connection, NEED_DATA, PAUSED
from .._events import (
    Data,
    EndOfMessage,
    Event,
    InformationalResponse,
    Request,
    Response,
)
from .._state import (
    CLIENT,
    ConnectionState,
    DONE,
    ERROR,
    IDLE,
    SERVER,
    SWITCHED_PROTOCOL,
)
from .._util import LocalProtocolError, RemoteProtocolError, Sentinel
from .helpers import get_all_events

RoleEvent = Union[Event, List[Event]]
InterimStatuses = Tuple[int, ...]


def _raw_responses(interim: InterimStatuses, final_status: int = 200) -> bytes:
    out = b""
    for status in interim:
        reason = {100: b"Continue", 103: b"Early Hints"}.get(status, b"")
        out += b"HTTP/1.1 %d %s\r\n\r\n" % (status, reason)
    out += b"HTTP/1.1 %d OK\r\nContent-Length: 0\r\n\r\n" % final_status
    return out


def _open_client_cycle(limit: Optional[int] = None) -> Connection:
    """A CLIENT connection that has sent a complete GET request, so the
    abstract server state machine is in SEND_RESPONSE and can accept 1xx."""
    c = Connection(CLIENT, max_informational_responses=limit)
    c.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())
    return c


def _chunked_pump(
    conn: Connection, data: bytes, chunk_size: int = 3
) -> Iterator[Event]:
    """Feed *data* in tiny chunks, pumping all currently-available events
    after each chunk; yields the events delivered before any error."""
    for i in range(0, len(data), chunk_size):
        conn.receive_data(data[i : i + chunk_size])
        while True:
            event = conn.next_event()
            if event in (NEED_DATA, PAUSED):
                break
            yield cast(Event, event)


# A two-connection fake network link whose ends can each be given the same
# (or different) informational-response budget. Mirrors the semantics of
# tests.helpers.ConnectionPair.
class _LimitedPair:
    def __init__(
        self,
        client_limit: Optional[int] = None,
        server_limit: Optional[int] = None,
    ) -> None:
        self.client = Connection(CLIENT, max_informational_responses=client_limit)
        self.server = Connection(SERVER, max_informational_responses=server_limit)

    def send(self, role: Type[Sentinel], events: RoleEvent) -> List[Event]:
        if not isinstance(events, list):
            events = [events]
        sender = self.client if role is CLIENT else self.server
        receiver = self.server if role is CLIENT else self.client
        data = b""
        closed = False
        for event in events:
            chunk = sender.send(event)
            if chunk is None:
                closed = True
            else:
                data += chunk
        if data:
            receiver.receive_data(data)
        if closed:
            receiver.receive_data(b"")
        return get_all_events(receiver)


def test_default_is_unlimited() -> None:
    # With the default (None) the historical behavior is preserved: any
    # number of informational responses can be delivered before the final
    # response.
    c = _open_client_cycle()
    c.receive_data(_raw_responses((103,) * 50))
    events = get_all_events(c)
    assert sum(type(e) is InformationalResponse for e in events) == 50
    assert type(events[-2]) is Response
    assert type(events[-1]) is EndOfMessage


def test_limit_one_allows_a_single_103_before_final() -> None:
    c = _open_client_cycle(limit=1)
    c.receive_data(
        b"HTTP/1.1 103 Early Hints\r\n"
        b"Link: </style.css>; rel=preload; as=style\r\n\r\n"
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
    )
    assert get_all_events(c) == [
        InformationalResponse(
            status_code=103,
            headers=[(b"link", b"</style.css>; rel=preload; as=style")],
            reason=b"Early Hints",
        ),
        Response(
            status_code=200,
            headers=[(b"content-length", b"0")],
            reason=b"OK",
        ),
        EndOfMessage(),
    ]


@pytest.mark.parametrize("interim", [(103, 100), (103, 103), (100, 103), (100, 100)])
def test_limit_one_rejects_the_second_intermediate(interim: Tuple[int, int]) -> None:
    # Reaching the cap (the first 1xx) is allowed and delivered; the next
    # 1xx that would exceed the cap is rejected at the moment it is parsed.
    c = _open_client_cycle(limit=1)
    c.receive_data(_raw_responses(interim))
    first = c.next_event()
    assert isinstance(first, InformationalResponse)
    assert first.status_code == interim[0]
    with pytest.raises(RemoteProtocolError, match="max_informational_responses"):
        c.next_event()
    # The failed receive puts the peer state into ERROR, as usual.
    assert c.their_state is ERROR


def test_limit_two_allows_two_and_resets_after_start_next_cycle() -> None:
    # Cycle 1: exactly two intermediates (103 + 100) then the final 200.
    c = _open_client_cycle(limit=2)
    c.receive_data(_raw_responses((103, 100)))
    events = get_all_events(c)
    assert [type(e) for e in events] == [
        InformationalResponse,
        InformationalResponse,
        Response,
        EndOfMessage,
    ]
    assert c._cstate.states == {CLIENT: DONE, SERVER: DONE}
    assert c._cstate.informational_response_count == 2

    # Completing the cycle and calling start_next_cycle resets the budget.
    c.start_next_cycle()
    assert c._cstate.states == {CLIENT: IDLE, SERVER: IDLE}
    assert c._cstate.informational_response_count == 0

    # Cycle 2: a single 103 is accepted again under the same cap of 2.
    c.send(Request(method="GET", target="/next", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())
    c.receive_data(_raw_responses((103,)))
    events = get_all_events(c)
    assert [type(e) for e in events] == [
        InformationalResponse,
        Response,
        EndOfMessage,
    ]
    assert c._cstate.informational_response_count == 1


def test_rejection_works_when_data_arrives_in_small_chunks() -> None:
    # The budget is checked when a complete 1xx event is extracted, so
    # arbitrary chunking of the wire bytes must not change the outcome.
    c = _open_client_cycle(limit=1)
    delivered: List[Event] = []
    with pytest.raises(RemoteProtocolError, match="max_informational_responses"):
        for event in _chunked_pump(c, _raw_responses((103, 100)), chunk_size=3):
            delivered.append(event)
    assert len(delivered) == 1
    assert type(delivered[0]) is InformationalResponse
    assert delivered[0].status_code == 103


def test_send_side_enforces_the_same_budget() -> None:
    # A server configured with the cap rejects the (N+1)th 1xx at send()
    # with the local error type, and its own state goes to ERROR.
    s = Connection(SERVER, max_informational_responses=1)
    s.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
    assert get_all_events(s) == [
        Request(method="GET", target="/", headers=[("host", "example.com")]),
        EndOfMessage(),
    ]

    wire = s.send(
        InformationalResponse(status_code=103, headers=[("Link", "</x>; rel=preload")])
    )
    assert wire is not None and wire.startswith(b"HTTP/1.1 103")

    with pytest.raises(LocalProtocolError, match="max_informational_responses"):
        s.send(InformationalResponse(status_code=100, headers=[]))
    assert s.our_state is ERROR


def test_send_side_exactly_at_cap_completes_cycle_and_resets() -> None:
    s = Connection(SERVER, max_informational_responses=2)
    s.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
    assert get_all_events(s) == [
        Request(method="GET", target="/", headers=[("host", "example.com")]),
        EndOfMessage(),
    ]

    s.send(InformationalResponse(status_code=103, headers=[]))
    s.send(InformationalResponse(status_code=100, headers=[]))
    # The cap is inclusive: the second 1xx was allowed, and the final
    # response is not counted at all.
    s.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    s.send(EndOfMessage())
    assert s._cstate.states == {CLIENT: DONE, SERVER: DONE}

    s.start_next_cycle()
    assert s._cstate.informational_response_count == 0

    s.receive_data(b"GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n")
    assert get_all_events(s) == [
        Request(method="GET", target="/next", headers=[("host", "example.com")]),
        EndOfMessage(),
    ]
    # The new cycle's budget is fresh: one 103 is fine even though the
    # previous cycle used both slots.
    s.send(InformationalResponse(status_code=103, headers=[]))
    s.send(Response(status_code=200, headers=[("Content-Length", "0")]))
    s.send(EndOfMessage())


def test_pair_limit_two_full_cycles_both_sides_agree() -> None:
    # End-to-end through a fake link, with the same cap on both connections:
    # cycle 1 carries two intermediates (103 + 100) and passes; after
    # start_next_cycle cycle 2 carries one 103 and passes. This is the
    # acceptance matrix from the feature request, exercised on both sides.
    pair = _LimitedPair(client_limit=2, server_limit=2)

    assert pair.send(
        CLIENT,
        [Request(method="GET", target="/", headers=[("Host", "a")]), EndOfMessage()],
    ) == [
        Request(method="GET", target="/", headers=[("host", "a")]),
        EndOfMessage(),
    ]

    received = pair.send(
        SERVER,
        [
            InformationalResponse(
                status_code=103, headers=[("Link", "</a>; rel=preload")]
            ),
            InformationalResponse(status_code=100, headers=[]),
            Response(status_code=200, headers=[("Content-Length", "0")]),
            EndOfMessage(),
        ],
    )
    assert received == [
        InformationalResponse(
            status_code=103, headers=[(b"link", b"</a>; rel=preload")]
        ),
        InformationalResponse(status_code=100, headers=[]),
        Response(status_code=200, headers=[(b"content-length", b"0")]),
        EndOfMessage(),
    ]
    assert pair.client.states == pair.server.states == {CLIENT: DONE, SERVER: DONE}
    assert pair.client._cstate.informational_response_count == 2
    assert pair.server._cstate.informational_response_count == 2

    pair.client.start_next_cycle()
    pair.server.start_next_cycle()

    assert pair.send(
        CLIENT,
        [
            Request(method="GET", target="/next", headers=[("Host", "a")]),
            EndOfMessage(),
        ],
    ) == [
        Request(method="GET", target="/next", headers=[("host", "a")]),
        EndOfMessage(),
    ]
    received = pair.send(
        SERVER,
        [
            InformationalResponse(status_code=103, headers=[]),
            Response(status_code=200, headers=[("Content-Length", "0")]),
            EndOfMessage(),
        ],
    )
    assert received == [
        InformationalResponse(status_code=103, headers=[]),
        Response(status_code=200, headers=[(b"content-length", b"0")]),
        EndOfMessage(),
    ]
    assert pair.client._cstate.informational_response_count == 1
    assert pair.server._cstate.informational_response_count == 1


def test_pair_limit_one_rejects_at_second_intermediate_on_each_side() -> None:
    # Receive orientation: a capped client talking to an unlimited server
    # gets the first 1xx and a RemoteProtocolError on the second.
    client = _open_client_cycle(limit=1)
    server = Connection(SERVER)
    server.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
    get_all_events(server)
    wire = (
        server.send(InformationalResponse(status_code=103, headers=[]))
        + server.send(InformationalResponse(status_code=100, headers=[]))
        + server.send(Response(status_code=200, headers=[("Content-Length", "0")]))
        + server.send(EndOfMessage())
    )
    client.receive_data(wire)
    assert type(client.next_event()) is InformationalResponse
    with pytest.raises(RemoteProtocolError):
        client.next_event()

    # Send orientation: a capped server refuses the second 1xx locally, so
    # the violating event is never written to the wire.
    pair = _LimitedPair(client_limit=None, server_limit=1)
    pair.send(
        CLIENT,
        [Request(method="GET", target="/", headers=[("Host", "a")]), EndOfMessage()],
    )
    pair.server.send(InformationalResponse(status_code=103, headers=[]))
    with pytest.raises(LocalProtocolError):
        pair.server.send(InformationalResponse(status_code=100, headers=[]))


def test_101_switch_is_not_counted_even_with_zero_budget() -> None:
    # A switching 101 keeps its original upgrade semantics and never
    # consumes the 1xx budget -- even a cap of 0 does not block it.
    c = Connection(CLIENT, max_informational_responses=0)
    c.send(
        Request(
            method="GET",
            target="/",
            headers=[("Host", "example.com"), ("Upgrade", "websocket")],
        )
    )
    c.send(EndOfMessage())
    c.receive_data(
        b"HTTP/1.1 101 Switching Protocols\r\n"
        b"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
    )
    event = c.next_event()
    assert isinstance(event, InformationalResponse)
    assert event.status_code == 101
    assert c.their_state is SWITCHED_PROTOCOL
    assert c._cstate.informational_response_count == 0


def test_103_before_101_still_upgrades_under_limit_one() -> None:
    # One counted 103 consumes the single slot; the following switching
    # 101 is excluded and the connection switches as usual.
    c = Connection(CLIENT, max_informational_responses=1)
    c.send(
        Request(
            method="GET",
            target="/",
            headers=[("Host", "example.com"), ("Upgrade", "websocket")],
        )
    )
    c.send(EndOfMessage())
    c.receive_data(
        b"HTTP/1.1 103 Early Hints\r\n\r\n"
        b"HTTP/1.1 101 Switching Protocols\r\n"
        b"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
    )
    first = c.next_event()
    assert isinstance(first, InformationalResponse)
    assert first.status_code == 103
    second = c.next_event()
    assert isinstance(second, InformationalResponse)
    assert second.status_code == 101
    assert c.their_state is SWITCHED_PROTOCOL
    assert c._cstate.informational_response_count == 1


def test_server_can_send_101_with_zero_budget() -> None:
    s = Connection(SERVER, max_informational_responses=0)
    s.receive_data(b"GET / HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\n\r\n")
    assert get_all_events(s) == [
        Request(
            method="GET",
            target="/",
            headers=[(b"host", b"example.com"), (b"upgrade", b"websocket")],
        ),
        EndOfMessage(),
    ]
    wire = s.send(
        InformationalResponse(
            status_code=101,
            headers=[("Upgrade", "websocket"), ("Connection", "Upgrade")],
        )
    )
    assert wire is not None and wire.startswith(b"HTTP/1.1 101")
    assert s.our_state is SWITCHED_PROTOCOL


def test_100_continue_flow_unchanged_with_budget() -> None:
    # Regression guard for the normal Expect: 100-continue handshake: the
    # waiting flag is set by the request and cleared by the 100 on both
    # ends, and the full request/response cycle still completes.
    pair = _LimitedPair(client_limit=1, server_limit=1)
    pair.send(
        CLIENT,
        Request(
            method="POST",
            target="/",
            headers=[
                ("Host", "example.com"),
                ("Content-Length", "100"),
                ("Expect", "100-continue"),
            ],
        ),
    )
    assert pair.client.client_is_waiting_for_100_continue
    assert pair.server.they_are_waiting_for_100_continue

    assert pair.send(SERVER, [InformationalResponse(status_code=100, headers=[])]) == [
        InformationalResponse(status_code=100, headers=[])
    ]
    assert not pair.client.client_is_waiting_for_100_continue
    assert not pair.server.they_are_waiting_for_100_continue

    # The client now sends the body and end of message; the server's
    # content-length reader reassembles it.
    assert pair.send(CLIENT, [Data(data=b"x" * 100), EndOfMessage()]) == [
        Data(data=b"x" * 100),
        EndOfMessage(),
    ]
    assert pair.send(
        SERVER,
        [Response(status_code=200, headers=[("Content-Length", "0")]), EndOfMessage()],
    ) == [
        Response(status_code=200, headers=[(b"content-length", b"0")]),
        EndOfMessage(),
    ]
    assert pair.client.states == pair.server.states == {CLIENT: DONE, SERVER: DONE}


def test_103_headers_and_chunked_body_unchanged_with_budget() -> None:
    # Regression guard for 103 Early Hints header delivery and a chunked
    # final response whose chunks arrive through the state machine.
    pair = _LimitedPair(client_limit=1, server_limit=1)
    pair.send(
        CLIENT,
        [Request(method="GET", target="/", headers=[("Host", "a")]), EndOfMessage()],
    )

    assert pair.send(
        SERVER,
        [
            InformationalResponse(
                status_code=103,
                headers=[
                    ("Link", "</app.js>; rel=preload; as=script"),
                    ("X-Hint", "yes"),
                ],
            )
        ],
    ) == [
        InformationalResponse(
            status_code=103,
            headers=[
                (b"link", b"</app.js>; rel=preload; as=script"),
                (b"x-hint", b"yes"),
            ],
        )
    ]

    assert pair.send(
        SERVER,
        [
            Response(status_code=200, headers=[("Transfer-Encoding", "chunked")]),
            Data(data=b"hello"),
            EndOfMessage(),
        ],
    ) == [
        Response(status_code=200, headers=[(b"transfer-encoding", b"chunked")]),
        Data(data=b"hello", chunk_start=True, chunk_end=True),
        EndOfMessage(),
    ]
    assert pair.client.states == pair.server.states == {CLIENT: DONE, SERVER: DONE}


def test_alias_keyword_max_1xx_responses() -> None:
    # The feature is described in terms of "1xx" as well; the alias keeps
    # that spelling working with identical semantics.
    c = Connection(CLIENT, max_1xx_responses=1)
    c.send(Request(method="GET", target="/", headers=[("Host", "example.com")]))
    c.send(EndOfMessage())
    c.receive_data(_raw_responses((103, 100)))
    first = c.next_event()
    assert isinstance(first, InformationalResponse)
    assert first.status_code == 103
    with pytest.raises(RemoteProtocolError, match="max_informational_responses"):
        c.next_event()


def test_connection_state_budget_and_reset_directly() -> None:
    cs = ConnectionState(max_informational_responses=1)
    assert cs.informational_response_count == 0
    cs.process_event(CLIENT, Request)
    cs.process_event(SERVER, InformationalResponse)
    assert cs.informational_response_count == 1
    with pytest.raises(LocalProtocolError, match="max_informational_responses"):
        cs.process_event(SERVER, InformationalResponse)

    # A fresh state machine driven through a full cycle resets via
    # start_next_cycle even with a tight budget of 2.
    cs = ConnectionState(max_informational_responses=2)
    cs.process_event(CLIENT, Request)
    cs.process_event(SERVER, InformationalResponse)
    cs.process_event(SERVER, InformationalResponse)
    cs.process_event(SERVER, Response)
    cs.process_event(CLIENT, EndOfMessage)
    cs.process_event(SERVER, EndOfMessage)
    assert cs.states == {CLIENT: DONE, SERVER: DONE}
    cs.start_next_cycle()
    assert cs.states == {CLIENT: IDLE, SERVER: IDLE}
    assert cs.informational_response_count == 0


def test_invalid_role_still_validated() -> None:
    with pytest.raises(ValueError):
        Connection("CLIENT", max_informational_responses=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad_limit", [-1, 1.5, "1", True])
def test_invalid_limit_value_rejected(bad_limit: object) -> None:
    with pytest.raises(ValueError):
        Connection(CLIENT, max_informational_responses=bad_limit)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        Connection(CLIENT, max_1xx_responses=bad_limit)  # type: ignore[arg-type]
