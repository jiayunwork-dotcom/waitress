"""Regression tests for replacing a response before any socket byte is sent.

The boundary for ``start_response(status, headers, exc_info=...)`` and for
the channel's uncaught-exception fallback is now whether a positive number of
bytes has been returned by ``socket.send`` for the response, not whether the
response headers have merely been queued in the channel outbufs.

The tests below use a real :class:`waitress.channel.HTTPChannel` with a
scripted socket for deterministic boundary/race coverage, plus in-process
``create_server`` integration tests over real TCP sockets.
"""

import http.client
import sys
import threading
import time
import unittest

from waitress import wasyncore
from waitress.adjustments import Adjustments
from waitress.buffers import OverflowableBuffer
from waitress.channel import HTTPChannel
from waitress.server import create_server
from waitress.task import WSGITask


class DummyLogger:
    def __init__(self):
        self.exceptions = []
        self.warnings = []

    def info(self, *args):
        pass

    def warning(self, msg, *args):
        self.warnings.append(msg % args)

    def exception(self, msg, *args):
        self.exceptions.append(msg % args)


class ScriptedSocket:
    """An in-memory socket whose ``send`` result is scriptable."""

    def __init__(self, send_fn=None):
        self.sent = b""
        self.closed = False
        self._send_fn = send_fn or (lambda data: 0)
        self._fileno = 424242

    def setblocking(self, *args):
        pass

    def fileno(self):
        return self._fileno

    def getsockopt(self, level, option):
        return 2048

    def send(self, data):
        num_sent = self._send_fn(data)
        if num_sent:
            self.sent += data[:num_sent]
        return num_sent

    def close(self):
        self.closed = True


class ScriptedServer:
    def __init__(self, adj):
        self.adj = adj
        self.server_name = "localhost"
        self.effective_port = 80
        self.active_channels = {}
        self.application = None
        self.trigger_pulled = 0
        self.tasks = []

    def pull_trigger(self):
        self.trigger_pulled += 1

    def add_task(self, task):
        self.tasks.append(task)


class ScriptedRequest:
    def __init__(self, version="1.1", headers=None, path="/"):
        self.version = version
        self.command = "GET"
        self.path = path
        self.request_uri = path
        self.query = ""
        self.url_scheme = "http"
        self.expect_continue = False
        self.headers_finished = True
        self.headers = headers if headers is not None else {"CONNECTION": "keep-alive"}
        self.error = None
        self.closed = False

    def get_body_stream(self):
        return None

    def close(self):
        self.closed = True


class ReplacementAdjustments(Adjustments):
    send_bytes = 1
    outbuf_high_watermark = 16777216
    outbuf_overflow = 1024
    expose_tracebacks = False
    log_socket_errors = False


def make_channel(send_fn=None, adj=None):
    adj = adj or ReplacementAdjustments()
    sock = ScriptedSocket(send_fn)
    server = ScriptedServer(adj)
    channel = HTTPChannel(server, sock, ("127.0.0.1", 1), adj, map={})
    channel.logger = DummyLogger()
    return channel, sock, server


def make_task(channel, request=None):
    request = request or ScriptedRequest()
    channel.requests = [request]
    task = WSGITask(channel, request)
    task.logger = channel.logger
    return task, request


def peek_queued(channel):
    """Non-consuming concatenation of everything still queued."""
    chunks = []
    for outbuf in channel.outbufs:
        if len(outbuf):
            chunks.append(outbuf.get(-1))
    return b"".join(chunks)


class TestResponseReplacementBoundary(unittest.TestCase):
    def test_queued_but_not_sent_replacement_via_write_callback(self):
        # The original regression: the first write queues the old status
        # line/headers/body and every send returns zero (socket not writable
        # / EAGAIN), yet the app's exception handler replaces the response.
        channel, sock, server = make_channel(lambda data: 0)
        task, request = make_task(channel)

        old_body = b"old-body!!"
        new_body = b"error page"

        def app(environ, start_response):
            write = start_response(
                "200 OK",
                [("Content-Length", str(len(old_body))), ("X-Old", "1")],
            )
            write(old_body)
            try:
                raise RuntimeError("next segment failed")
            except RuntimeError:
                write_error = start_response(
                    "500 Internal Server Error",
                    [
                        ("Content-Length", str(len(new_body))),
                        ("X-New", "2"),
                        ("Content-Type", "text/plain"),
                    ],
                    sys.exc_info(),
                )
                write_error(new_body)
                return []

        server.application = app
        task.service()

        queued = peek_queued(channel)
        self.assertIn(b"HTTP/1.1 500 Internal Server Error", queued)
        self.assertIn(b"X-New: 2", queued)
        self.assertIn(new_body, queued)
        # Nothing of the old response may survive in the queue.
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertNotIn(b"X-Old", queued)
        self.assertNotIn(old_body, queued)
        # The scripted socket never received a byte during the task.
        self.assertEqual(sock.sent, b"")
        # Accounting was handed back and the queue is consistent.
        self.assertEqual(channel.total_outbufs_len, len(queued))
        self.assertEqual(
            channel.out_bytes_appended - channel.out_bytes_sent,
            channel.total_outbufs_len,
        )

        # Once the socket accepts data, exactly the replacement goes out.
        sock._send_fn = lambda data: len(data)
        channel._flush_some()
        self.assertEqual(sock.sent, queued)
        self.assertNotIn(b"HTTP/1.1 200 OK", sock.sent)

    def test_replacement_via_returned_iterator(self):
        # The replacement can also be delivered by the iterable returned to
        # the task after start_response(exc_info) accepted the replacement.
        channel, sock, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)
        new_body = b"replacement body"

        def app(environ, start_response):
            start_response("200 OK", [("Content-Length", "3")])
            try:
                raise ValueError("boom before body")
            except ValueError:
                start_response(
                    "500 Oops",
                    [("Content-Length", str(len(new_body)))],
                    sys.exc_info(),
                )
            return [new_body]

        server.application = app
        task.service()
        queued = peek_queued(channel)
        self.assertTrue(queued.startswith(b"HTTP/1.1 500 Oops"))
        self.assertTrue(queued.endswith(new_body))
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertEqual(sock.sent, b"")

    def test_replacement_from_inside_app_iterator_after_old_chunks_queued(self):
        # The application iterator streams an old chunk, then catches the
        # generation failure itself and calls start_response(exc_info=...)
        # before yielding the replacement body.  The framed old chunk and
        # old chunked headers must be revoked as well.
        channel, sock, server = make_channel(lambda data: 0)
        task, request = make_task(channel)
        task.version = "1.1"
        request.headers["CONNECTION"] = "keep-alive"
        new_body = b"generator error page"

        def app(environ, start_response):
            start_response("200 OK", [("Content-Type", "text/plain")])

            def guarded():
                yield b"old-chunk"
                try:
                    raise RuntimeError("next generator chunk failed")
                except RuntimeError:
                    start_response(
                        "500 Generator Error",
                        [
                            ("Content-Length", str(len(new_body))),
                            ("Content-Type", "text/plain"),
                        ],
                        sys.exc_info(),
                    )
                    yield new_body

            return guarded()

        server.application = app
        task.service()
        queued = peek_queued(channel)
        self.assertIn(b"HTTP/1.1 500 Generator Error", queued)
        self.assertIn(new_body, queued)
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertNotIn(b"old-chunk", queued)
        self.assertNotIn(b"Transfer-Encoding", queued)
        self.assertEqual(sock.sent, b"")
        self.assertFalse(task.chunked_response)
        self.assertEqual(task.content_length, len(new_body))

    def test_zero_send_result_does_not_count_as_sent(self):
        channel, sock, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "2")])
            write(b"ab")
            try:
                raise RuntimeError("x")
            except RuntimeError:
                write_error = start_response(
                    "500", [("Content-Length", "1")], sys.exc_info()
                )
                write_error(b"z")
            return []

        server.application = app
        task.service()
        self.assertEqual(channel.out_bytes_sent, 0)
        self.assertIn(b"HTTP/1.1 500\r\n", peek_queued(channel))

    def test_full_positive_send_refuses_and_reraises_original(self):
        channel, sock, server = make_channel(lambda data: len(data))
        task, _ = make_task(channel)

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "5")])
            write(b"old!!")
            try:
                raise RuntimeError("original failure")
            except RuntimeError:
                start_response("500 Internal Server Error", [], sys.exc_info())

        server.application = app
        with self.assertRaises(RuntimeError) as cm:
            task.service()
        self.assertEqual(str(cm.exception), "original failure")
        # The old response reached the socket; no replacement was queued.
        self.assertIn(b"HTTP/1.1 200 OK", sock.sent)
        self.assertNotIn(b"500", sock.sent)
        self.assertIsNotNone(task.response_start_pos)

    def test_one_byte_of_status_line_counts_as_sent(self):
        state = {"calls": 0}

        def send(data):
            state["calls"] += 1
            return 1 if state["calls"] == 1 else 0

        channel, sock, server = make_channel(send)
        task, _ = make_task(channel)

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "5")])
            write(b"old!!")
            try:
                raise KeyError("original")
            except KeyError:
                start_response("500", [], sys.exc_info())

        server.application = app
        with self.assertRaises(KeyError):
            task.service()
        self.assertEqual(channel.out_bytes_sent, 1)
        # Exactly the first byte of the status line ("H" of "HTTP/1.1 ...")
        # reached the socket, which is enough to refuse the replacement.
        self.assertEqual(sock.sent, b"H")
        self.assertNotIn(b"500", sock.sent)

    def test_replacement_uses_new_chunked_rules(self):
        # The old response was chunked without Content-Length; the replacement
        # also omits Content-Length and must be framed chunked from scratch,
        # with exactly one terminator from the new response.
        channel, sock, server = make_channel(lambda data: 0)
        task, request = make_task(channel)
        request.headers["CONNECTION"] = "keep-alive"
        task.version = "1.1"

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Type", "text/plain")])
            write(b"aa")
            write(b"bb")
            try:
                raise RuntimeError("chunk generation failed")
            except RuntimeError:
                write_error = start_response(
                    "500 Internal Server Error",
                    [("Content-Type", "text/plain")],
                    sys.exc_info(),
                )
                write_error(b"cc")
                write_error(b"dd")
                return []

        server.application = app
        task.service()
        queued = peek_queued(channel)
        self.assertIn(b"HTTP/1.1 500 Internal Server Error", queued)
        self.assertIn(b"Transfer-Encoding: chunked", queued)
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertNotIn(b"2\r\naa\r\n", queued)
        self.assertNotIn(b"2\r\nbb\r\n", queued)
        # New chunk framing and the single terminator produced by finish().
        self.assertIn(b"2\r\ncc\r\n", queued)
        self.assertIn(b"2\r\ndd\r\n", queued)
        self.assertTrue(queued.endswith(b"0\r\n\r\n"), queued[-20:])
        self.assertEqual(queued.count(b"0\r\n\r\n"), 1)

    def test_second_start_response_without_exc_info_still_asserts(self):
        channel, _, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)

        def app(environ, start_response):
            start_response("200 OK", [])
            start_response("201 Created", [])

        server.application = app
        with self.assertRaises(AssertionError):
            task.execute()

    def test_queued_100_continue_prefix_is_preserved_before_replacement(self):
        # A 100-Continue line for the same connection may already share the
        # front output buffer with the old response.  Revocation must truncate
        # only the old-response suffix and leave the continue bytes queued so
        # they are still sent first and in order.
        channel, sock, server = make_channel(lambda data: 0)
        continue_request = ScriptedRequest()
        continue_request.expect_continue = True
        channel.request = continue_request
        channel.send_continue()
        self.assertEqual(peek_queued(channel), b"HTTP/1.1 100 Continue\r\n\r\n")

        task, _ = make_task(channel)
        new_body = b"after-continue error"

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "4")])
            write(b"OLD!")
            try:
                raise RuntimeError("fail")
            except RuntimeError:
                write_error = start_response(
                    "500 Replacement",
                    [("Content-Length", str(len(new_body)))],
                    sys.exc_info(),
                )
                write_error(new_body)
                return []

        server.application = app
        task.service()

        queued = peek_queued(channel)
        self.assertTrue(queued.startswith(b"HTTP/1.1 100 Continue\r\n\r\n"))
        self.assertIn(b"HTTP/1.1 500 Replacement", queued)
        self.assertIn(new_body, queued)
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertNotIn(b"OLD!", queued)

        sock._send_fn = lambda data: len(data)
        channel._flush_some()
        self.assertEqual(sock.sent, queued)
        self.assertEqual(
            sock.sent.find(b"HTTP/1.1 100 Continue"),
            0,
        )
        self.assertLess(
            sock.sent.find(b"HTTP/1.1 100 Continue"),
            sock.sent.find(b"HTTP/1.1 500 Replacement"),
        )


class TestChannelExceptionFallback(unittest.TestCase):
    def test_uncaught_exception_zero_sent_emits_default_500(self):
        channel, sock, server = make_channel(lambda data: 0)
        request = ScriptedRequest()
        channel.requests = [request]

        def app(environ, start_response):
            start_response("200 OK", [("Content-Length", "5")])

            def gen():
                yield b"old!!"
                raise ValueError("generator blew up")

            return gen()

        server.application = app
        channel.service()  # must handle the exception and run ErrorTask

        queued = peek_queued(channel)
        self.assertIn(b"HTTP/1.1 500 Internal Server Error", queued)
        self.assertIn(
            b"The server encountered an unexpected internal server error", queued
        )
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)
        self.assertNotIn(b"old!!", queued)
        self.assertEqual(sock.sent, b"")
        # The generated error response closes the connection per existing rule.
        self.assertTrue(channel.close_when_flushed)
        self.assertTrue(request.closed)

    def test_uncaught_exception_after_send_closes_without_error_page(self):
        channel, sock, server = make_channel(lambda data: len(data))
        request = ScriptedRequest()
        channel.requests = [request]

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "5")])
            write(b"old!!")
            raise ValueError("after bytes were sent")

        server.application = app
        channel.service()

        self.assertIn(b"HTTP/1.1 200 OK", sock.sent)
        self.assertNotIn(b"500 Internal Server Error", sock.sent)
        self.assertTrue(channel.close_when_flushed)
        # The channel must not have constructed/serviced a default error task.
        self.assertEqual(channel.server.tasks, [])

    def test_app_exc_info_refusal_then_channel_closes(self):
        # The app's start_response(exc_info) re-raises because bytes were
        # sent; channel.service catches it and applies the close rule.
        channel, sock, server = make_channel(lambda data: len(data))
        request = ScriptedRequest()
        channel.requests = [request]

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "5")])
            write(b"old!!")
            try:
                raise RuntimeError("app failure")
            except RuntimeError:
                start_response("500", [], sys.exc_info())

        server.application = app
        channel.service()
        self.assertIn(b"HTTP/1.1 200 OK", sock.sent)
        self.assertNotIn(b"HTTP/1.1 500", sock.sent)
        self.assertTrue(channel.close_when_flushed)

    def test_pipelined_previous_response_sent_in_order(self):
        channel, sock, server = make_channel(lambda data: 0)
        request1 = ScriptedRequest(path="/first")
        request2 = ScriptedRequest(path="/second")
        channel.requests = [request1, request2]

        def app(environ, start_response):
            if environ["PATH_INFO"] == "/first":
                body = b"FIRST-RESPONSE"
                start_response("200 OK", [("Content-Length", str(len(body)))])
                return [body]
            write = start_response("200 OK", [("Content-Length", "4")])
            write(b"OLD2")
            try:
                raise RuntimeError("second request failed")
            except RuntimeError:
                body = b"NEW2"
                write_error = start_response(
                    "500 Replacement",
                    [("Content-Length", str(len(body)))],
                    sys.exc_info(),
                )
                write_error(body)
                return []

        server.application = app
        channel.service()  # request 1; chains the next task onto the dummy queue
        self.assertEqual(channel.requests, [request2])
        channel.service()  # request 2

        queued = peek_queued(channel)
        first_pos = queued.find(b"HTTP/1.1 200 OK")
        second_pos = queued.find(b"HTTP/1.1 500 Replacement")
        self.assertGreaterEqual(first_pos, 0)
        self.assertGreater(second_pos, first_pos)
        # The earlier request's complete body precedes the replacement.
        self.assertIn(b"FIRST-RESPONSE", queued[first_pos:second_pos])
        # The failed second response's old bytes are gone.
        self.assertNotIn(b"OLD2", queued)
        self.assertTrue(queued[second_pos:].endswith(b"\r\n\r\nNEW2"))
        self.assertTrue(request1.closed)
        self.assertTrue(request2.closed)


class TestRevocationResourceCleanup(unittest.TestCase):
    def test_queued_temp_file_is_closed_when_old_response_revoked(self):
        adj = ReplacementAdjustments()  # outbuf_overflow=1024 -> temp spill
        channel, sock, server = make_channel(lambda data: 0, adj=adj)
        task, _ = make_task(channel)
        big = b"x" * 200000
        captured = {}

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", str(len(big)))])
            write(b"H" * 100)
            write(big)
            old_buffer = channel.outbufs[-1]
            captured["buffer"] = old_buffer
            captured["file"] = getattr(getattr(old_buffer, "buf", None), "file", None)
            try:
                raise RuntimeError("big response failed")
            except RuntimeError:
                write_error = start_response(
                    "500", [("Content-Length", "2")], sys.exc_info()
                )
                write_error(b"ok")
            return []

        server.application = app
        task.service()

        old_buffer = captured["buffer"]
        self.assertIsNotNone(captured["file"])
        self.assertTrue(captured["file"].closed)
        self.assertNotIn(old_buffer, channel.outbufs)
        queued = peek_queued(channel)
        self.assertIn(b"HTTP/1.1 500", queued)
        self.assertNotIn(b"x" * 100, queued)

    def test_revocation_releases_queue_capacity(self):
        channel, _, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)

        def app(environ, start_response):
            write = start_response("200 OK", [("Content-Length", "10")])
            write(b"0123456789")
            try:
                raise RuntimeError("fail")
            except RuntimeError:
                write_error = start_response(
                    "500", [("Content-Length", "1")], sys.exc_info()
                )
                write_error(b"z")
            return []

        server.application = app
        task.service()
        queued = peek_queued(channel)
        # Only the small replacement remains counted; the old body and
        # headers were released from the queue accounting.
        self.assertEqual(channel.total_outbufs_len, len(queued))
        self.assertIn(b"HTTP/1.1 500", queued)
        self.assertTrue(queued.endswith(b"\r\n\r\nz"))
        self.assertNotIn(b"0123456789", queued)
        self.assertNotIn(b"HTTP/1.1 200 OK", queued)

    def test_close_outbuf_swallows_close_errors(self):
        channel, _, _ = make_channel(lambda data: 0)

        class BadOutbuf:
            def close(self):
                raise OSError("close failed")

        # Closing a revoked buffer that fails must not break the replacement.
        channel._close_outbuf(BadOutbuf())
        self.assertEqual(len(channel.logger.exceptions), 1)

    def test_revoke_truncates_cut_buffer_and_closes_followers(self):
        # The discard point is inside a buffer that also holds retained
        # prefix bytes (e.g. a queued 100-Continue); whole buffers after it
        # belong entirely to the revoked response and must be closed.
        channel, _, _ = make_channel(lambda data: 0)

        class SpyBuffer:
            def __init__(self, length):
                self._length = length
                self.closed = False

            def __len__(self):
                return self._length

            def close(self):
                self.closed = True

        cut = OverflowableBuffer(1024)
        cut.append(b"PREFIX")  # 6 bytes of earlier output to retain
        cut.append(b"OLD-HEADER")  # revoked suffix inside the same buffer
        follower = SpyBuffer(9)
        channel.outbufs = [cut, follower]
        channel.total_outbufs_len = len(cut) + len(follower)
        channel.out_bytes_appended = channel.total_outbufs_len
        channel.out_bytes_sent = 0
        task, _ = make_task(channel)
        task.response_start_pos = 6  # right after the retained prefix

        self.assertTrue(channel.revoke_response_output(task))
        self.assertEqual(cut.get(-1), b"PREFIX")
        self.assertTrue(follower.closed)
        self.assertNotIn(follower, channel.outbufs)
        self.assertIs(channel.outbufs[0], cut)
        self.assertEqual(channel.total_outbufs_len, 6)
        self.assertEqual(channel.out_bytes_appended, 6)

    def test_revoke_with_no_queued_suffix_reconciles_accounting(self):
        channel, _, _ = make_channel(lambda data: 0)
        channel.outbufs = []
        channel.total_outbufs_len = 0
        channel.out_bytes_appended = 10
        channel.out_bytes_sent = 10
        task, _ = make_task(channel)
        task.response_start_pos = 10

        self.assertTrue(channel.revoke_response_output(task))
        self.assertEqual(channel.total_outbufs_len, 0)
        self.assertEqual(channel.out_bytes_appended, channel.out_bytes_sent)


class TestBufferTruncation(unittest.TestCase):
    def test_strbuf_stage_truncate(self):
        buf = OverflowableBuffer(1024)
        buf.append(b"abcdefghij")
        buf.truncate(4)
        self.assertEqual(len(buf), 4)
        self.assertEqual(buf.get(-1), b"abcd")
        with self.assertRaises(ValueError):
            buf.truncate(99)
        with self.assertRaises(ValueError):
            buf.truncate(-1)

    def test_file_stage_truncate_after_consuming_prefix(self):
        buf = OverflowableBuffer(1024)
        buf.append(b"a" * 9000)  # moves to a BytesIO-backed buffer
        self.assertIsNotNone(buf.buf)
        buf.skip(100, True)  # 100 prefix bytes consumed/sent
        self.assertEqual(len(buf), 8900)
        buf.truncate(50)
        self.assertEqual(len(buf), 50)
        self.assertEqual(buf.get(-1), b"a" * 50)
        with self.assertRaises(ValueError):
            buf.buf.truncate_remaining(999999)
        buf.close()

    def test_tempfile_stage_truncate(self):
        buf = OverflowableBuffer(100)
        buf.append(b"b" * 200000)  # spills to a temporary file
        self.assertTrue(buf.overflowed)
        buf.skip(1000, True)
        buf.truncate(37)
        self.assertEqual(len(buf), 37)
        self.assertEqual(buf.get(-1), b"b" * 37)
        buf.close()


class TestSendRevokeRace(unittest.TestCase):
    def test_overlapping_send_and_revoke_is_send_first_ordering(self):
        # Deterministic overlap: the flusher is inside socket.send while
        # holding outbuf_lock; the revoker can only proceed afterwards and
        # must observe the positive send and refuse the replacement.
        channel, sock, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)

        def queue_old():
            task.status = "200 OK"
            task.complete = True
            task.content_length = 5
            task.write(b"old!!")

        queue_old()
        self.assertEqual(channel.out_bytes_sent, 0)

        inside_send = threading.Event()
        release_send = threading.Event()
        flush_done = threading.Event()
        revoke_result = {}

        def blocking_send(data):
            inside_send.set()
            self.assertTrue(release_send.wait(5))
            return len(data)

        sock._send_fn = blocking_send

        def flush():
            channel._flush_some_if_lockable()
            flush_done.set()

        flusher = threading.Thread(target=flush)
        flusher.start()
        self.assertTrue(inside_send.wait(5))

        # The flush holds outbuf_lock across the send; wait until another
        # thread's non-blocking acquire fails.
        deadline = time.time() + 5
        while time.time() < deadline:
            if not channel.outbuf_lock.acquire(False):
                break
            channel.outbuf_lock.release()
            time.sleep(0.005)

        revoker = threading.Thread(
            target=lambda: revoke_result.setdefault(
                "accepted", channel.revoke_response_output(task)
            )
        )
        revoker.start()
        time.sleep(0.05)  # let the revoker block on the lock

        release_send.set()
        flusher.join(5)
        revoker.join(5)
        self.assertTrue(flush_done.wait(5))
        self.assertFalse(flusher.is_alive())
        self.assertFalse(revoker.is_alive())

        self.assertIs(revoke_result.get("accepted"), False)
        # The overlapping flush won the ordering: the old response was sent.
        self.assertGreater(channel.out_bytes_sent, 0)
        self.assertIn(b"HTTP/1.1 200 OK", sock.sent)

    def test_revoke_then_send_ordering_leaves_only_replacement(self):
        # The other linearization: no positive send happens before revoke, so
        # revocation wins and a later flush carries only the replacement.
        channel, sock, server = make_channel(lambda data: 0)
        task, _ = make_task(channel)
        task.status = "200 OK"
        task.complete = True
        task.content_length = 5
        task.write(b"old!!")
        self.assertTrue(channel.revoke_response_output(task))
        task.reset_response_state()
        task.status = "500 New"
        task.complete = True
        task.content_length = 3
        task.write(b"new")
        sock._send_fn = lambda data: len(data)
        channel._flush_some()
        self.assertEqual(sock.sent.count(b"HTTP/"), 1)
        self.assertIn(b"HTTP/1.1 500 New", sock.sent)
        self.assertNotIn(b"old!!", sock.sent)


class _Gate:
    def __init__(self):
        self.open_event = threading.Event()

    def is_open(self):
        return self.open_event.is_set()

    def release(self):
        self.open_event.set()


class _GatedChannel(HTTPChannel):
    """Channel whose sends return zero until the test opens the gate."""

    def send(self, data, do_close=True):
        gate = getattr(self.server, "replacement_gate", None)
        if gate is not None and not gate.is_open():
            return 0
        return super().send(data, do_close=do_close)


class TestCreateServerReplacementIntegration(unittest.TestCase):
    def _start_server(self, app, channel_class=None, gate=None, **kwargs):
        self.srv = create_server(
            app,
            host="127.0.0.1",
            port=0,
            _start=True,
            threads=2,
            **kwargs,
        )
        if channel_class is not None:
            self.srv.channel_class = channel_class
        if gate is not None:
            self.srv.replacement_gate = gate
        self.thread = threading.Thread(target=self.srv.run, daemon=True)
        self.thread.start()
        self.port = self.srv.effective_port

    def tearDown(self):
        srv = getattr(self, "srv", None)
        if srv is None:
            return
        try:
            srv.task_dispatcher.shutdown()
            srv.close()
            wasyncore.close_all(srv._map)
        except Exception:  # pragma: no cover - teardown best effort
            pass
        self.thread.join(timeout=5)
        self.srv = None

    def test_gated_socket_replacement_over_real_tcp(self):
        old_body = b"old-stream-" + b"z" * 88  # exactly 100 bytes
        new_body = b"replacement error page body"
        state = {
            "old_queued": threading.Event(),
            "replaced": threading.Event(),
            "result": {},
        }
        gate = _Gate()

        def app(environ, start_response):
            path = environ["PATH_INFO"]
            if path == "/replace":
                write = start_response(
                    "200 OK",
                    [
                        ("Content-Length", str(len(old_body))),
                        ("Content-Type", "text/plain"),
                    ],
                )
                write(old_body)
                state["old_queued"].set()
                try:
                    raise RuntimeError("next segment failed")
                except RuntimeError:
                    start_response(
                        "500 Internal Server Error",
                        [
                            ("Content-Length", str(len(new_body))),
                            ("Content-Type", "text/plain; charset=utf-8"),
                        ],
                        sys.exc_info(),
                    )
                    state["replaced"].set()
                    return [new_body]
            if path == "/ok":
                body = b"second request ok"
                start_response("200 OK", [("Content-Length", str(len(body)))])
                return [body]
            start_response("404 Not Found", [("Content-Length", "0")])
            return []

        self._start_server(app, channel_class=_GatedChannel, gate=gate)

        def client():
            try:
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
                conn.request("GET", "/replace")
                response = conn.getresponse()
                state["result"]["status"] = response.status
                state["result"]["headers"] = {
                    k.lower(): v for k, v in response.getheaders()
                }
                state["result"]["body"] = response.read()
                # The replacement response keeps the connection alive; a
                # second pipelined-style request on the same connection must
                # be served in order.
                conn.request("GET", "/ok")
                second = conn.getresponse()
                state["result"]["status2"] = second.status
                state["result"]["body2"] = second.read()
                conn.close()
            except Exception as exc:  # pragma: no cover - reported below
                state["result"]["error"] = exc

        client_thread = threading.Thread(target=client, daemon=True)
        client_thread.start()

        self.assertTrue(state["old_queued"].wait(5))
        self.assertTrue(state["replaced"].wait(5))
        # Let any attempt to flush the old (revoked) output pass while the
        # gate is still closed; then allow real sends.
        time.sleep(0.1)
        gate.release()
        client_thread.join(timeout=15)
        self.assertFalse(client_thread.is_alive())

        result = state["result"]
        self.assertNotIn("error", result, result.get("error"))
        self.assertEqual(result["status"], 500)
        self.assertEqual(result["body"], new_body)
        self.assertEqual(result["headers"].get("content-length"), str(len(new_body)))
        self.assertEqual(result["status2"], 200)
        self.assertEqual(result["body2"], b"second request ok")

    def test_fixture_replacement_usage_via_create_server(self):
        from tests.fixtureapps.replace_error import (
            ERROR_BODY,
            app as fixture_app,
        )

        self._start_server(fixture_app)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("GET", "/before_write")
            response = conn.getresponse()
            body = response.read()
            self.assertEqual(response.status, 500)
            self.assertEqual(body, ERROR_BODY)
            self.assertEqual(response.getheader("Content-Length"), str(len(ERROR_BODY)))

            # The connection remains usable and the next response is ordered.
            conn.request("GET", "/")
            second = conn.getresponse()
            second_body = second.read()
            self.assertEqual(second.status, 200)
            self.assertEqual(second_body, b"replace-error fixture ok\n")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
