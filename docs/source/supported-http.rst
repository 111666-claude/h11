Details of our HTTP support for HTTP nerds
==========================================

.. currentmodule:: h11

h11 is an HTTP/1.1 library: by default it emits HTTP/1.1 request and
response lines, and its full keep-alive/pipelining support is designed
around HTTP/1.1 semantics. It can nevertheless talk to HTTP/1.0 clients
and servers, and -- with an explicit opt-in -- support the old HTTP/1.0
``Connection: keep-alive`` pseudo-standard as well.

We fully support HTTP/1.1 keep-alive.

We have a little bit of support for HTTP/1.1 pipelining -- basically
the minimum that's required by the standard. In server mode we can
handle pipelined requests in a serial manner, responding completely to
each request before reading the next (and our API is designed to make
it easy for servers to keep this straight). Client mode doesn't
support pipelining at all. As far as I can tell, this matches the
state of the art in all the major HTTP implementations: the consensus
seems to be that HTTP/1.1 pipelining was a nice try but unworkable in
practice, and if you really need pipelining to work then instead of
trying to fix HTTP/1.1 you should switch to HTTP/2.0.

The HTTP/1.0 ``Connection: keep-alive`` pseudo-standard is supported in
an explicitly opt-in mode: pass ``allow_http10_keep_alive=True`` to
:class:`Connection` (the ``http10_keep_alive`` keyword is an alias).
The default behavior is unchanged -- with the flag off, every HTTP/1.0
message disables keep-alive and the connection moves to
:data:`MUST_CLOSE` after the cycle, and h11 refuses to emit HTTP/1.0
request/response lines (it raises :class:`LocalProtocolError`, just as
before).

With the flag on, an HTTP/1.0 connection may be reused via
:meth:`Connection.start_next_cycle` only when *all* of the following
hold:

- both the request and the response explicitly carry
  ``Connection: keep-alive`` -- the two sides must agree; a single
  offer is not enough;
- neither message carries ``Connection: close`` (a comma-separated list
  containing ``close`` counts as closing);
- both messages have a definite, self-delimiting length, i.e. they are
  framed by ``Content-Length`` (which includes the implicit length 0
  of a bodyless ``GET``/``HEAD``). An EOF-delimited body (h11's
  ``http/1.0`` framing), ``Transfer-Encoding: chunked``, or a body
  truncated before its declared length can never support reuse.

When acting as a server in this mode, h11 automatically adds
``Connection: keep-alive`` to a legal HTTP/1.0 response that meets
these conditions (unless the application already set a ``Connection``
header, which is then preserved verbatim), and it will emit a genuine
``HTTP/1.0`` status line for a :class:`Response` constructed with
``http_version="1.0"`` instead of rewriting it to 1.1. Likewise, a client
Connection with the flag enabled may send :class:`Request` events with
``http_version="1.0"``. Cases that cannot be safely reused -- a
``Connection: close`` from either side, a lengthless EOF-delimited
response, a truncated body, or a protocol upgrade/``CONNECT`` switch --
still transition to :data:`MUST_CLOSE` (or the switch states) exactly as
in the default semantics. HTTP/1.1 behavior is completely unaffected by
the flag.

Of the headers defined in RFC 7230, the ones h11 knows and has some
special-case logic to care about are: ``Connection:``,
``Transfer-Encoding:``, ``Content-Length:``, ``Host:``, ``Upgrade:``,
and ``Expect:`` (which is really from `RFC 7231
<https://tools.ietf.org/html/rfc7231#section-5.1.1>`_ but
whatever). The other headers in RFC 7230 are ``TE:``, ``Trailer:``,
and ``Via:``; h11 also supports these in the sense that it ignores
them and that's really all it should be doing.

Transfer-Encoding support: we only know ``chunked``, not ``gzip`` or
``deflate``. We're in good company in this: node.js at least doesn't
handle anything besides ``chunked`` either. So I'm not too worried
about this being a problem in practice. But I'm not majorly opposed to
adding support for more features here either.

A quirk in our :class:`Response` encoding: we don't bother including
ascii status messages -- instead of ``200 OK`` we just say
``200``. This is totally legal and no program should care, and it lets
us skip carrying around a pointless table of status message strings,
but I suppose it might be worth fixing at some point.

When parsing chunked encoding, we parse but discard "chunk
extensions". This is an extremely obscure feature that allows
arbitrary metadata to be interleaved into a chunked transfer
stream. This metadata has no standard uses, and proxies are allowed to
strip it out. I don't think anyone will notice this lack, but it could
be added if someone really wants it; I just ran out of energy for
implementing weirdo features no-one uses.

Currently we *do* implement support for "obsolete line folding" when
reading HTTP headers. This is an optional part of the spec --
conforming HTTP/1.1 implementations MUST NOT send continuation lines,
and conforming HTTP/1.1 servers MAY send 400 Bad Request responses
back at clients who do send them (`ref
<https://tools.ietf.org/html/rfc7230#section-3.2.4>`_). I'm tempted to
remove this support, since it adds some complicated and ugly code
right at the center of the request/response parsing loop, and I'm not
sure whether anyone actually needs it. Unfortunately a few major
implementations that I spot-checked (node.js, go) do still seem to
support reading such headers (but not generating them), so it might or
might not be obsolete in practice -- it's hard to know.
