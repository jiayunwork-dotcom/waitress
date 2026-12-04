import socket
import threading
import unittest

from waitress import wasyncore
from waitress.server import create_server

dummy_app = object()


class BaseTestCase(unittest.TestCase):
    def _serve(self, app, **kw):
        self.srv = create_server(
            app,
            host="127.0.0.1",
            port=0,
            _start=True,
            **kw,
        )
        self.thread = threading.Thread(target=self.srv.run, daemon=True)
        self.thread.start()
        self.port = self.srv.effective_port

    def tearDown(self):
        srv = getattr(self, "srv", None)
        if srv is None:
            return
        # Let in-flight tasks finish before tearing the sockets down so the
        # worker threads do not race with the closed trigger.
        srv.task_dispatcher.shutdown()
        srv.close()
        try:
            wasyncore.close_all(srv._map)
        except Exception:  # pragma: nocover
            pass
        self.thread.join(timeout=5)
        self.srv = None

    def _request(self, body, headers=None, path="/"):
        import http.client

        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("POST", path, body=body, headers=headers or {})
        response = conn.getresponse()
        data = response.read()
        conn.close()
        return data


class TestInbufMemoryBudgetIntegration(BaseTestCase):
    def test_omitted_budget_used_is_None(self):
        self._serve(dummy_app)
        self.assertIsNone(self.srv.inbuf_memory_used())

    def test_small_body_counted_while_app_runs(self):
        read_event = threading.Event()
        proceed_event = threading.Event()
        observed = {}

        def app(environ, start_response):
            environ["wsgi.input"].read()
            observed["used"] = self.srv.inbuf_memory_used()
            read_event.set()
            proceed_event.wait(timeout=5)
            start_response("200 OK", [("Content-Length", "5")])
            return [b"done!"]

        self._serve(app, threads=1, inbuf_overflow=1000, inbuf_memory_budget=100)

        result = {}

        def client():
            result["data"] = self._request(b"a" * 40)

        thread = threading.Thread(target=client)
        thread.start()
        self.assertTrue(read_event.wait(timeout=5))
        # The body is still held for the running application.
        self.assertEqual(observed["used"], 40)
        self.assertLessEqual(observed["used"], 100)
        proceed_event.set()
        thread.join(timeout=5)
        self.assertEqual(result["data"], b"done!")
        # Once the response is done the body is released.
        self.assertEqual(self.srv.inbuf_memory_used(), 0)

    def test_body_larger_than_budget_delivered_in_full(self):
        def app(environ, start_response):
            body = environ["wsgi.input"].read()
            start_response(
                "200 OK",
                [("Content-Length", str(len(body)))],
            )
            return [body]

        self._serve(app, threads=4, inbuf_overflow=1000, inbuf_memory_budget=10)
        payload = b"x" * 500
        self.assertEqual(self._request(payload), payload)
        self.assertEqual(self.srv.inbuf_memory_used(), 0)

    def test_two_concurrent_bodies_never_exceed_budget(self):
        read_event = threading.Event()
        proceed_event = threading.Event()
        counts = {"running": 0}
        lock = threading.Lock()
        peak = {"used": 0}

        def app(environ, start_response):
            body = environ["wsgi.input"].read()
            with lock:
                counts["running"] += 1
            used = self.srv.inbuf_memory_used()
            with lock:
                peak["used"] = max(peak["used"], used)
            read_event.set()
            proceed_event.wait(timeout=5)
            start_response(
                "200 OK",
                [("Content-Length", str(len(body)))],
            )
            return [body]

        self._serve(app, threads=4, inbuf_overflow=1000, inbuf_memory_budget=50)

        results = {}

        def client(name):
            results[name] = self._request(b"y" * 40)

        threads = [
            threading.Thread(target=client, args=(name,)) for name in ("a", "b")
        ]
        for thread in threads:
            thread.start()
        self.assertTrue(read_event.wait(timeout=5))
        # Both bodies together hold at most the budget.  A body that does not
        # fit is served from a temporary file instead.
        self.assertLessEqual(peak["used"], 50)
        proceed_event.set()
        for thread in threads:
            thread.join(timeout=5)
        self.assertEqual(results["a"], b"y" * 40)
        self.assertEqual(results["b"], b"y" * 40)

    def test_chunked_body_counted_without_overhead(self):
        def app(environ, start_response):
            body = environ["wsgi.input"].read()
            start_response(
                "200 OK",
                [("Content-Length", str(len(body)))],
            )
            return [body]

        self._serve(app, threads=2, inbuf_overflow=1000, inbuf_memory_budget=1000)
        # 20 bytes of body spread over several chunks; chunk framing itself
        # must not be charged against the budget.
        chunked = b"".join(
            b"%d\r\n%s\r\n" % (len(part), part) for part in (b"hello", b"world")
        ) + b"0\r\n\r\n"
        conn = _RawConnection(self.port)
        conn.send(
            b"POST / HTTP/1.1\r\n"
            b"Host: localhost\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"\r\n"
            + chunked
        )
        data = conn.read_response()
        conn.close()
        self.assertEqual(data, b"helloworld")
        self.assertEqual(self.srv.inbuf_memory_used(), 0)

    def test_wsi_input_survives_client_disconnect(self):
        # When the client goes away while the application is still running
        # the body buffered for it must remain readable until the app is done.
        read_event = threading.Event()
        proceed_event = threading.Event()
        observed = {}

        def app(environ, start_response):
            body = environ["wsgi.input"].read()
            observed["body"] = body
            read_event.set()
            proceed_event.wait(timeout=5)
            start_response(
                "200 OK",
                [("Content-Length", str(len(body)))],
            )
            return [body]

        self._serve(app, threads=2, inbuf_overflow=1000, inbuf_memory_budget=100)

        conn = _RawConnection(self.port)
        payload = b"z" * 30
        conn.send(
            b"POST / HTTP/1.1\r\n"
            b"Host: localhost\r\n"
            b"Content-Length: %d\r\n"
            b"\r\n" % len(payload)
            + payload
        )
        self.assertTrue(read_event.wait(timeout=5))
        # Client disconnects while the app is still working on the response.
        conn.close()
        # Give the server loop a chance to observe the disconnect.
        import time

        time.sleep(0.2)
        proceed_event.set()
        # The application was able to read the complete body.
        self.assertEqual(observed["body"], payload)


class _RawConnection:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.sock.settimeout(5)
        self.data = b""

    def send(self, data):
        self.sock.sendall(data)

    def read_response(self):
        # Read until the connection is closed by the server.
        while True:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:  # pragma: nocover
                break
            if not chunk:
                break
            self.data += chunk
        self.sock.close()
        _, body = self.data.split(b"\r\n\r\n", 1)
        return body

    def close(self):
        self.sock.close()
