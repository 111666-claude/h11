# Validation of HTTP/1.1 request-target forms.
#
# RFC 9112 section 3.2 defines four forms for the request-target and ties
# each form to the request method:
#
#     request-target = origin-form     ; absolute-path [ "?" query ]
#                    / absolute-form   ; absolute-URI
#                    / authority-form  ; uri-host ":" port (CONNECT only)
#                    / asterisk-form   ; "*" (OPTIONS only)
#
# h11 has historically been deliberately lenient here: apart from rejecting
# whitespace and control characters, it accepted any request-target. This
# module implements the opt-in strict validation used by
# ``Connection(strict_request_targets=True)``; the default stays lenient.

import re
from typing import FrozenSet, Optional, Tuple

from ._headers import Headers
from ._util import LocalProtocolError

_SCHEME_RE = re.compile(rb"[A-Za-z][A-Za-z0-9+.\-]*\Z")
_PORT_RE = re.compile(rb"[0-9]+\Z")
_IP_LITERAL_RE = re.compile(rb"[0-9A-Za-z:._%~!$&'()*+,;=\-]+\Z")

_UNRESERVED = frozenset(
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
)
_SUB_DELIMS = frozenset(b"!$&'()*+,;=")
_HEXDIG = frozenset(b"0123456789ABCDEFabcdef")
_USERINFO_EXTRA = frozenset(b":")


def _valid_component(value: bytes, extra: FrozenSet[int] = frozenset()) -> bool:
    # Validates *( unreserved / sub-delims / pct-encoded / extra ), the
    # grammar shared by RFC 3986's reg-name and userinfo productions.
    i = 0
    n = len(value)
    while i < n:
        char = value[i]
        if char == ord("%"):
            if i + 2 >= n or value[i + 1] not in _HEXDIG or value[i + 2] not in _HEXDIG:
                return False
            i += 3
        elif char in _UNRESERVED or char in _SUB_DELIMS or char in extra:
            i += 1
        else:
            return False
    return True


def _parse_authority(
    authority: bytes, *, allow_userinfo: bool
) -> Optional[Tuple[bytes, Optional[bytes]]]:
    # Parse an RFC 3986 authority (``[userinfo "@"] host [":" port]``) into
    # (host, port-or-None). The host is returned exactly as written, including
    # the brackets of an IP literal; callers compare hosts case-insensitively.
    #
    # Returns None if the authority is malformed. Userinfo, when allowed, is
    # parsed and then discarded: RFC 9112 section 3.2 says the Host header is
    # compared against the authority excluding userinfo.
    if b"@" in authority:
        if not allow_userinfo:
            return None
        userinfo, _, authority = authority.rpartition(b"@")
        if not userinfo or not _valid_component(userinfo, _USERINFO_EXTRA):
            return None

    if authority.startswith(b"["):
        close = authority.find(b"]")
        if close < 0:
            return None
        ip_literal = authority[1:close]
        if not ip_literal or not _IP_LITERAL_RE.fullmatch(ip_literal):
            return None
        host = authority[: close + 1]
        rest = authority[close + 1 :]
        if not rest:
            return (host, None)
        if not rest.startswith(b":"):
            return None
        port = rest[1:]
        if not _PORT_RE.fullmatch(port):
            return None
        return (host, port)

    if authority.count(b":") > 1:
        return None
    host, sep, port = authority.partition(b":")
    if not host or not _valid_component(host):
        return None
    if sep:
        if not _PORT_RE.fullmatch(port):
            return None
        return (host, port)
    return (host, None)


def _parse_absolute_form(target: bytes) -> Optional[Tuple[bytes, Optional[bytes]]]:
    # Only absolute URIs that carry an authority (e.g. ``http://example.com/x``,
    # the form a proxy receives) are accepted. In particular this rejects bare
    # ``host:port`` strings, which RFC 3986 would otherwise read as an opaque
    # URI whose scheme happens to be the host name.
    scheme, sep, rest = target.partition(b"://")
    if not sep or not _SCHEME_RE.fullmatch(scheme) or not rest:
        return None
    end = len(rest)
    for delimiter in (b"/", b"?"):
        index = rest.find(delimiter)
        if index >= 0:
            end = min(end, index)
    authority = rest[:end]
    if not authority:
        return None
    return _parse_authority(authority, allow_userinfo=True)


def _host_header_value(headers: Headers) -> Optional[bytes]:
    for name, value in headers:
        if name == b"host":
            return value
    return None


def _check_absolute_form_matches_host(
    target: bytes,
    authority: Tuple[bytes, Optional[bytes]],
    headers: Headers,
) -> None:
    # RFC 9112 section 3.2: when the request-target includes an authority,
    # the Host field value must match it, except that userinfo is excluded and
    # host names compare case-insensitively.
    host_value = _host_header_value(headers)
    if host_value is None:
        # HTTP/1.0 requests are allowed to omit Host entirely. (HTTP/1.1
        # requests without Host were already rejected by the Request
        # constructor.)
        return
    parsed_host = _parse_authority(host_value, allow_userinfo=False)
    if parsed_host is None:
        raise LocalProtocolError(
            "invalid Host header for absolute-form request-target {!r}: {!r}".format(
                target, host_value
            )
        )
    authority_host, authority_port = authority
    host_host, host_port = parsed_host
    if authority_host.lower() != host_host.lower() or authority_port != host_port:
        raise LocalProtocolError(
            "request-target authority {!r} does not match Host: {!r}".format(
                authority_host
                + (b"" if authority_port is None else b":" + authority_port),
                host_value,
            )
        )


def validate_request_target(method: bytes, target: bytes, headers: Headers) -> None:
    """Validate the request-target form for *method* (RFC 9112 section 3.2).

    Raises :exc:`LocalProtocolError` when the target does not use the form
    required for the method. This is only called from
    ``Connection(strict_request_targets=True)``; by default h11 keeps its
    lenient historical behavior and accepts any syntactically valid target.
    """
    if not target:
        raise LocalProtocolError("empty request-target")
    # RFC 9112 section 3.2: the request-target never includes a fragment.
    if b"#" in target:
        raise LocalProtocolError(
            "request-target must not contain a fragment: {!r}".format(target)
        )

    if method == b"CONNECT":
        # authority-form: uri-host ":" port. The target is exactly the
        # authority section that the connection will be tunneled to.
        authority = _parse_authority(target, allow_userinfo=False)
        if authority is None or authority[1] is None:
            raise LocalProtocolError(
                "CONNECT requires an authority-form request-target "
                "(uri-host ':' port), not {!r}".format(target)
            )
        return

    if target == b"*":
        # asterisk-form is only for a server-wide OPTIONS request.
        if method != b"OPTIONS":
            raise LocalProtocolError(
                "asterisk-form request-target '*' is only valid for "
                "OPTIONS, not {!r}".format(method)
            )
        return

    if target.startswith(b"/"):
        # origin-form: absolute-path [ "?" query ]. Fragments were rejected
        # above, and the Request constructor already rejected spaces and
        # control characters.
        return

    # Everything else must be absolute-form.
    authority = _parse_absolute_form(target)
    if authority is None:
        raise LocalProtocolError(
            "request-target {!r} is neither origin-form nor a valid "
            "absolute-form URI".format(target)
        )
    _check_absolute_form_matches_host(target, authority, headers)
