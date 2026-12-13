"""Client disconnects (incl. Windows WinError 10053) must be silent.

Regression: a 500 handler tried to send its error JSON to a client
that had already gone; on Windows that raised ConnectionAbortedError
[WinError 10053] out of end_headers(), and socketserver printed a
full traceback that buried the root cause.
"""
import contextlib
import io
import os
import socket
import struct
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.web import CLIENT_DISCONNECT_ERRORS, make_handler, serve


class RaisingWriter:
    def __init__(self, exc):
        self.exc = exc

    def write(self, data):
        raise self.exc

    def flush(self):
        raise self.exc


class CollectingWriter:
    def __init__(self):
        self.data = b""

    def write(self, data):
        self.data += data
        return len(data)

    def flush(self):
        pass


def bare_handler(app=None):
    handler_cls = make_handler(app)
    handler = handler_cls.__new__(handler_cls)
    handler.headers = {}
    handler.close_connection = False
    handler._response_started = False
    handler._headers_buffer = []
    handler.request_version = "HTTP/1.1"
    handler.command = "GET"
    handler.requestline = "GET / HTTP/1.1"
    return handler


DISCONNECTS = [
    BrokenPipeError(32, "Broken pipe"),
    ConnectionAbortedError(10053, "An established connection was aborted "
                                  "by the software in your host machine"),
    ConnectionResetError(10054, "An existing connection was forcibly "
                                "closed by the remote host"),
]


class SendBytesDisconnectTests(unittest.TestCase):
    def test_disconnect_tuple_covers_windows_abort(self):
        self.assertIn(ConnectionAbortedError, CLIENT_DISCONNECT_ERRORS)
        self.assertIn(ConnectionResetError, CLIENT_DISCONNECT_ERRORS)
        self.assertIn(BrokenPipeError, CLIENT_DISCONNECT_ERRORS)

    def test_send_json_swallows_disconnect_on_write(self):
        for exc in DISCONNECTS:
            with self.subTest(exc=type(exc).__name__):
                handler = bare_handler()
                handler.wfile = RaisingWriter(exc)
                # Real send_response/send_header/end_headers run; the
                # failure surfaces from wfile.write, as in the report.
                self.assertFalse(handler.send_json({"error": "x"}, status=500))
                self.assertTrue(handler.close_connection)

    def test_send_bytes_swallows_disconnect_in_end_headers(self):
        # Exact screenshot shape: WinError 10053 out of end_headers().
        handler = bare_handler()
        handler.wfile = CollectingWriter()

        def aborting_end_headers():
            raise ConnectionAbortedError(10053, "connection aborted")

        handler.end_headers = aborting_end_headers
        self.assertFalse(handler.send_bytes(b"hello"))
        self.assertTrue(handler.close_connection)

    def test_send_json_success_returns_true(self):
        handler = bare_handler()
        handler.wfile = CollectingWriter()
        self.assertTrue(handler.send_json({"ok": True}))
        self.assertIn(b'{"ok": true}', handler.wfile.data)
        self.assertFalse(handler.close_connection)


class ExplodingApp:
    """cached_stats blows up, so /api/stats takes the 500 path."""

    def cached_stats(self):
        time.sleep(0.3)  # let the client vanish before the 500 is sent
        raise RuntimeError("root cause boom\nsecond line")


class DoGetServerErrorTests(unittest.TestCase):
    def test_root_cause_logged_once_and_500_disconnect_is_silent(self):
        handler = bare_handler(ExplodingApp())
        handler.path = "/api/stats?token=should-not-be-logged"
        handler.wfile = RaisingWriter(
            ConnectionAbortedError(10053, "connection aborted"))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            handler.do_GET()  # must not raise
        lines = [line for line in out.getvalue().splitlines() if line.strip()]
        self.assertEqual(len(lines), 1, out.getvalue())
        self.assertIn("[web] GET /api/stats failed: RuntimeError: "
                      "root cause boom second line", lines[0])
        self.assertNotIn("Traceback", out.getvalue())
        self.assertNotIn("should-not-be-logged", out.getvalue())
        self.assertTrue(handler.close_connection)


class RealSocketAbortTests(unittest.TestCase):
    def test_aborted_client_during_500_prints_no_traceback(self):
        server = serve(ExplodingApp(), "127.0.0.1", 0)
        handle_errors = []
        server.handle_error = lambda request, addr: handle_errors.append(addr)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out):
                thread.start()
                sock = socket.create_connection(("127.0.0.1", port), timeout=5)
                sock.sendall(b"GET /api/stats HTTP/1.1\r\n"
                             b"Host: localhost\r\n\r\n")
                # SO_LINGER with timeout 0 => RST on close, like a
                # browser/VPN aborting the connection (WinError 10053).
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                struct.pack("ii", 1, 0))
                sock.close()
                deadline = time.time() + 5
                while "root cause boom" not in out.getvalue() \
                        and time.time() < deadline:
                    time.sleep(0.05)
                time.sleep(0.3)  # let any traceback land before asserting
        finally:
            server.shutdown()
            server.server_close()
        logged = out.getvalue()
        self.assertEqual(logged.count("root cause boom"), 1, logged)
        self.assertNotIn("Traceback", logged)
        self.assertEqual(handle_errors, [])


if __name__ == "__main__":
    unittest.main()
