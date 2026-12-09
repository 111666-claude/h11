from typing import List, Optional, Tuple

import pytest

from .._connection import Connection, NEED_DATA
from .._events import EndOfMessage, Request
from .._state import CLIENT, ERROR, SERVER
from .._util import LocalProtocolError, RemoteProtocolError


def make_request(method: bytes, target: bytes, host: bytes = b"example.com") -> Request:
    return Request(method=method, target=target, headers=[(b"Host", host)])


def allowed(
    conn: Connection, method: bytes, target: bytes, host: bytes = b"example.com"
) -> bool:
    try:
        conn.send(make_request(method, target, host))
    except LocalProtocolError:
        return False
    return True


def wire(method: bytes, target: bytes, host: Optional[bytes] = b"example.com") -> bytes:
    data = method + b" " + target + b" HTTP/1.1\r\n"
    if host is not None:
        data += b"Host: " + host + b"\r\n"
    return data + b"\r\n"


def received(
    method: bytes,
    target: bytes,
    host: Optional[bytes] = b"example.com",
    splits: int = 1,
) -> object:
    # Feed the request line + headers in `splits` pieces, returning either the
    # resulting Request event or the exception raised while parsing it. This
    # exercises the "deterministic regardless of how the bytes are chopped
    # across reads" requirement.
    data = wire(method, target, host)
    conn = Connection(SERVER, strict_request_targets=True)
    step = max(1, (len(data) + splits - 1) // splits)
    position = 0
    event = None
    try:
        while position < len(data):
            conn.receive_data(data[position : position + step])
            position += step
            while True:
                event = conn.next_event()
                if event is NEED_DATA:
                    break
                if type(event) is Request:
                    return event
        return event
    except RemoteProtocolError as exc:
        return exc


REQUEST_TARGET_CASES: List[Tuple[bytes, bytes, bool]] = [
    # (method, target, valid)
    (b"GET", b"/ok", True),
    (b"GET", b"/ok?query=yes", True),
    (b"HEAD", b"/", True),
    (b"CONNECT", b"example.com:443", True),
    (b"CONNECT", b"example.com", False),
    (b"CONNECT", b"[::1]:443", True),
    (b"OPTIONS", b"*", True),
    (b"OPTIONS", b"/ok", True),
    (b"GET", b"http://example.com/path", True),
    (b"POST", b"https://example.com/path?x=y", True),
    # RFC 9112 section 3.2: authority-form is CONNECT-only.
    (b"CONNECT", b"/wrong", False),
    (b"CONNECT", b"http://example.com:443", False),
    # asterisk-form is OPTIONS-only.
    (b"GET", b"*", False),
    (b"POST", b"*", False),
    (b"CONNECT", b"*", False),
    # A bare host+port is neither origin-form nor absolute-form.
    (b"GET", b"example.com:443", False),
    (b"GET", b"example", False),
    # Fragments are never part of a request-target.
    (b"GET", b"/ok#fragment", False),
    (b"GET", b"http://example.com/path#fragment", False),
]


def test_request_target_forms_are_lenient_by_default() -> None:
    # Without the opt-in flag, all of these still parse as plain Requests --
    # this is the compatibility promise.
    for method, target, _valid in REQUEST_TARGET_CASES:
        conn = Connection(CLIENT)
        assert allowed(conn, method, target) is True
        server = Connection(SERVER)
        server.receive_data(wire(method, target))
        assert type(server.next_event()) is Request
        assert type(server.next_event()) is EndOfMessage


@pytest.mark.parametrize("method,target,valid", REQUEST_TARGET_CASES)
def test_strict_request_target_forms_on_send(
    method: bytes, target: bytes, valid: bool
) -> None:
    conn = Connection(CLIENT, strict_request_targets=True)
    assert allowed(conn, method, target) is valid


@pytest.mark.parametrize("method,target,valid", REQUEST_TARGET_CASES)
@pytest.mark.parametrize("splits", [1, 2, 3, 7])
def test_strict_request_target_forms_on_receive(
    method: bytes, target: bytes, valid: bool, splits: int
) -> None:
    result = received(method, target, splits=splits)
    if valid:
        assert type(result) is Request
        assert result.method == method
        assert result.target == target
    else:
        assert isinstance(result, RemoteProtocolError)


def test_strict_send_rejects_at_send_time() -> None:
    conn = Connection(CLIENT, strict_request_targets=True)
    with pytest.raises(LocalProtocolError):
        conn.send(make_request(b"CONNECT", b"/wrong"))


ABS_FORM_HOST_CASES = [
    (b"http://example.com/path", b"example.com", True),
    (b"http://EXAMPLE.com/path", b"example.com", True),
    (b"http://example.com/path", b"EXAMPLE.com", True),
    (b"http://example.com:80/path", b"example.com:80", True),
    (b"http://example.com:80/path", b"example.com", False),
    (b"http://example.com/path", b"example.com:80", False),
    (b"http://example.com/path", b"other.example", False),
    (b"http://other.example/path", b"example.com", False),
    (b"http://user@example.com/path", b"example.com", True),
    (b"https://example.com:443/path?x=y", b"example.com:443", True),
]


@pytest.mark.parametrize("target,host,valid", ABS_FORM_HOST_CASES)
def test_strict_absolute_form_host_must_match(
    target: bytes, host: bytes, valid: bool
) -> None:
    conn = Connection(CLIENT, strict_request_targets=True)
    assert allowed(conn, b"GET", target, host) is valid
    assert isinstance(
        received(b"GET", target, host), Request if valid else RemoteProtocolError
    )


def test_strict_absolute_form_host_case_insensitive() -> None:
    # A case-only difference in the host name must pass on both paths.
    conn = Connection(CLIENT, strict_request_targets=True)
    assert allowed(conn, b"GET", b"http://Example.COM/x", b"example.com") is True
    event = received(b"GET", b"http://Example.COM/x", b"example.com")
    assert type(event) is Request


def test_strict_absolute_form_allows_http10_without_host() -> None:
    # HTTP/1.0 requests may omit Host; the authority then has nothing to
    # disagree with, so strict mode accepts them.
    conn = Connection(SERVER, strict_request_targets=True)
    conn.receive_data(b"GET http://example.com/x HTTP/1.0\r\n\r\n")
    assert type(conn.next_event()) is Request
    assert type(conn.next_event()) is EndOfMessage


def test_strict_parses_uri_components() -> None:
    # Exercise the RFC 3986 component parsing: percent-encoded names, IP
    # literals, userinfo and an empty query/path, plus a few malformed
    # authorities that some lenient parsers would wave through.
    valid = [
        (b"CONNECT", b"ex%41mple.com:443"),
        (b"CONNECT", b"127.0.0.1:8080"),
        (b"CONNECT", b"[::1]:443"),
        (b"GET", b"http://example.com?"),
        (b"GET", b"http://example.com"),
        (b"GET", b"http://user:pass@example.com/x"),
        (b"GET", b"http://example.com:80/"),
    ]
    for method, target in valid:
        conn = Connection(CLIENT, strict_request_targets=True)
        host = b"example.com:80" if target.endswith(b":80/") else b"example.com"
        assert allowed(conn, method, target, host) is True
        if b"@" in target:
            host = b"EXAMPLE.com"
        assert isinstance(received(method, target, host), Request)

    # Case differences in the host name still compare equal.
    assert (
        allowed(
            Connection(CLIENT, strict_request_targets=True),
            b"GET",
            b"http://EXAMPLE.com/x",
            b"example.com",
        )
        is True
    )

    invalid = [
        (b"CONNECT", b":443"),  # empty host
        (b"CONNECT", b"example.com:"),  # empty port
        (b"CONNECT", b"user@example.com:443"),  # userinfo not allowed
        (b"CONNECT", b"example.com:port"),
        (b"CONNECT", b"[::1"),  # unterminated IP literal
        (b"GET", b"http://example.com/x#frag"),
        (b"GET", b"http:///x"),  # empty authority
        (b"GET", b"http://exa mple.com/x"),
    ]
    for method, target in invalid:
        conn = Connection(CLIENT, strict_request_targets=True)
        assert allowed(conn, method, target) is False
        assert isinstance(received(method, target), RemoteProtocolError)


def test_strict_absolute_form_host_ip_literal() -> None:
    conn = Connection(CLIENT, strict_request_targets=True)
    assert allowed(conn, b"GET", b"http://[::1]:8080/x", b"[::1]:8080") is True
    assert allowed(conn, b"GET", b"http://[::1]:8080/x", b"[::1]") is False


def test_strict_invalid_host_header_for_absolute_form() -> None:
    conn = Connection(CLIENT, strict_request_targets=True)
    with pytest.raises(LocalProtocolError):
        conn.send(
            Request(
                method=b"GET",
                target=b"http://example.com/x",
                headers=[(b"Host", b"not a host")],
            )
        )


@pytest.mark.parametrize(
    "alias",
    [
        "strict_target_validation",
        "strict_request_target",
        "request_target_validation",
        "validate_request_targets",
        "strict_targets",
    ],
)
def test_strict_target_validation_aliases(alias: str) -> None:
    kwargs = {alias: True}
    conn = Connection(CLIENT, **kwargs)
    assert allowed(conn, b"GET", b"/ok") is True
    conn = Connection(CLIENT, **kwargs)
    with pytest.raises(LocalProtocolError):
        conn.send(make_request(b"CONNECT", b"/wrong"))


def test_strict_mode_does_not_change_bare_request_events() -> None:
    # Strictness is a Connection property: constructing a Request directly
    # keeps the historical permissive behavior.
    req = Request(
        method=b"CONNECT", target=b"/wrong", headers=[(b"Host", b"example.com")]
    )
    assert req.target == b"/wrong"
    conn = Connection(CLIENT, strict_request_targets=True)
    with pytest.raises(LocalProtocolError):
        conn.send(req)


def test_strict_mode_still_works_after_valid_request() -> None:
    # A valid origin-form request goes out on a strict connection, then the
    # connection moves on normally.
    conn = Connection(CLIENT, strict_request_targets=True)
    conn.send(make_request(b"GET", b"/ok"))
    conn.send(EndOfMessage())
    assert conn.states[CLIENT] is not None


def test_strict_target_validation_rejects_before_state_change() -> None:
    # The error must be reported at the Request event itself; no part of the
    # next request/response cycle may be consumed by an invalid target.
    conn = Connection(SERVER, strict_request_targets=True)
    server_error = None
    conn.receive_data(b"CONNECT /wrong HTTP/1.1\r\nHost: example.com\r\n\r\n")
    with pytest.raises(RemoteProtocolError) as exc_info:
        conn.next_event()
    server_error = exc_info.value
    assert "authority-form" in str(server_error)
    assert conn.their_state is ERROR


def test_lenient_mode_accepts_absolute_form_with_mismatched_host() -> None:
    conn = Connection(SERVER)
    conn.receive_data(
        b"GET http://other.example/x HTTP/1.1\r\nHost: example.com\r\n\r\n"
    )
    assert type(conn.next_event()) is Request


def test_validate_request_target_exported_helper() -> None:
    # The validator is public so applications can run the same checks on a
    # bare Request without a strict Connection.
    from .. import validate_request_target

    headers = Request(
        method=b"GET", target=b"/ok", headers=[(b"Host", b"example.com")]
    ).headers
    validate_request_target(b"GET", b"/ok", headers)
    validate_request_target(b"CONNECT", b"example.com:443", headers)
    validate_request_target(b"OPTIONS", b"*", headers)
    for method, target in [
        (b"CONNECT", b"/wrong"),
        (b"GET", b"*"),
        (b"GET", b"example.com:443"),
    ]:
        with pytest.raises(LocalProtocolError):
            validate_request_target(method, target, headers)


def test_validate_request_target_malformed_components() -> None:
    # Directly exercise branches not worth routing through Connection.
    from .. import validate_request_target

    headers = Request(
        method=b"GET", target=b"/ok", headers=[(b"Host", b"example.com")]
    ).headers
    # A bad percent escape in the host.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"GET", b"http://ex%zzample.com/x", headers)
    # A bad percent escape in userinfo.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"GET", b"http://u%zzser@example.com/x", headers)
    # An empty port after an IP literal.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"CONNECT", b"[::1]:", headers)
    # Junk between the IP literal and the port.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"CONNECT", b"[::1]x", headers)
    # An empty IP literal.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"CONNECT", b"[]:443", headers)
    # More than one colon in a reg-name authority.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"CONNECT", b"a:b:c", headers)
    # An empty request-target can never reach h11's parser (the request line
    # needs content between the spaces), but the helper rejects it too.
    with pytest.raises(LocalProtocolError):
        validate_request_target(b"GET", b"", headers)
