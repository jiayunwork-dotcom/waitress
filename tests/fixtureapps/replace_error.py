##############################################################################
#
# Copyright (c) 2001, 2002 Zope Foundation and Contributors.
# All Rights Reserved.
#
# This software is subject to the provisions of the Zope Public License,
# Version 2.1 (ZPL).  A copy of the ZPL should accompany this distribution.
# THIS SOFTWARE IS PROVIDED "AS IS" AND ANY AND ALL EXPRESS OR IMPLIED
# WARRANTIES ARE DISCLAIMED, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF TITLE, MERCHANTABILITY, AGAINST INFRINGEMENT, AND FITNESS
# FOR A PARTICULAR PURPOSE.
#
##############################################################################
"""Example WSGI application that replaces a response with an error page.

The routes below show the supported pattern: while a response is being
streamed (through the ``write`` callback or an application iterator), a
failure that happens before Waitress has written any byte of the response
to the socket can still be turned into a replacement error response by
calling ``start_response`` again with ``sys.exc_info()``.

The replacement is only accepted while the response has not had a positive
``send`` result.  Once any byte (even part of the status line) has reached
the socket, the original exception is re-raised and the connection is
closed, exactly as for any response that started streaming.
"""

import sys

ERROR_BODY = (
    b"Internal Server Error\r\n\r\n"
    b"The application failed while producing the response and replaced "
    b"the not-yet-sent response with this error page."
)
ERROR_HEADERS = [
    ("Content-Type", "text/plain; charset=utf-8"),
    ("Content-Length", str(len(ERROR_BODY))),
]


def error_response():
    """Return the ``(status, headers, body)`` triple for the replacement."""
    return "500 Internal Server Error", list(ERROR_HEADERS), ERROR_BODY


def app(environ, start_response):  # pragma: no cover - exercised via tests
    path_info = environ.get("PATH_INFO", "/")

    if path_info == "/before_write":
        # The failure happens while preparing the first body chunk, before
        # any ``write()`` call or iterator chunk has queued a response
        # header.  The replacement is therefore always accepted.
        try:
            start_response("200 OK", [("Content-Type", "text/plain")])
            raise RuntimeError("could not produce the first body chunk")
        except Exception:
            status, headers, body = error_response()
            start_response(status, headers, sys.exc_info())
            return [body]

    if path_info == "/write_callback":
        # Stream the first part through the write callback, then fail while
        # producing the next segment.  Whether the replacement is accepted
        # depends on whether Waitress managed to send any byte to the socket
        # in the meantime; the pattern itself is the documented one.
        write = start_response(
            "200 OK",
            [
                ("Content-Type", "text/plain"),
                ("Content-Length", "20"),
            ],
        )
        try:
            write(b"0123456789")
            raise RuntimeError("could not produce the next body segment")
        except Exception:
            status, headers, body = error_response()
            # The returned callback writes the replacement body.
            write_error = start_response(status, headers, sys.exc_info())
            write_error(body)
            return []

    if path_info == "/guarded_iterator":
        # The application drives its own generator and handles the failure
        # inside the iterator, calling start_response(exc_info=...) before
        # yielding the replacement body.
        def guarded_iterable():
            try:
                yield b"first chunk\n"
                raise RuntimeError("iterator failed while producing next chunk")
            except Exception:
                status, headers, body = error_response()
                start_response(status, headers, sys.exc_info())
                yield body

        start_response("200 OK", [("Content-Type", "text/plain")])
        return guarded_iterable()

    # Default route: an ordinary successful response used to check that the
    # connection stays ordered and reusable after a replacement.
    body = b"replace-error fixture ok\n"
    start_response(
        "200 OK",
        [
            ("Content-Type", "text/plain"),
            ("Content-Length", str(len(body))),
        ],
    )
    return [body]
