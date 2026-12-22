"""REST total-timeout + response-body cap regressions (stdlib server)."""
import http.server
import threading
import time

from vazi.rest import RestClient
from vazi.client import VaziError


def _serve(handler):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, server.server_address[1]


def test_oversize_response_rejected_at_cap():
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = b"a" * 100_000
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server, port = _serve(Handler)
    try:
        client = RestClient(port=port, max_response_bytes=1024)
        try:
            client.health()
            raise AssertionError("oversize response accepted")
        except VaziError as err:
            assert "exceeds client bound" in str(err)
    finally:
        server.shutdown()


def test_trickling_response_hits_total_deadline():
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            try:
                for _ in range(100):
                    self.wfile.write(b"1\r\n \r\n")
                    self.wfile.flush()
                    time.sleep(0.05)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *args):
            pass

    server, port = _serve(Handler)
    try:
        client = RestClient(port=port, timeout=0.3)
        started = time.monotonic()
        try:
            client.health()
            raise AssertionError("trickling response accepted")
        except Exception:
            pass
        assert time.monotonic() - started < 2.0
    finally:
        server.shutdown()
