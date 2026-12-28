"""Behaviour of the proxy itself, against a small local server."""
import http.client
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from proxy_setup import SECRET, running_proxy


class Local(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.seen.append((self.command, self.requestline.split()[1], self.headers.items()))
        action = self.path.split("/")[-1].split("?")[0]
        if action == "truncated":
            self.send_response(200)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b"short")
            self.close_connection = True
        elif action == "slow":
            self.send_response(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.write(b"5\r\nfirst\r\n")
            self.server.gate.wait(10)
            self.wfile.write(b"4\r\nlast\r\n0\r\n\r\n")
        elif action == "refuse":
            self.send_response(403)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"no")
            self.connection.settimeout(1)
            try:
                while self.rfile.read(65536):
                    pass
            except OSError:
                pass
            self.close_connection = True
        else:
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(207, "Custom Reason")
            self.send_header("Set-Cookie", "a=1")
            self.send_header("Set-Cookie", "b=2")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

    do_HEAD = do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_GET


@pytest.fixture
def local():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Local)
    server.seen, server.gate = [], threading.Event()
    server.url = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.gate.set()
    server.shutdown()
    server.server_close()


def call(proxy, method, path, body=None, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", proxy.server_port, timeout=15)
    c.request(method, path, body=body, headers=headers or {})
    r = c.getresponse()
    result = r.status, r.read(), r
    c.close()
    return result


def test_request_and_response_are_unchanged(local):
    with running_proxy(local.url) as proxy:
        for method in ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"):
            body = b"data" if method in ("POST", "PUT", "PATCH") else None
            status, data, r = call(proxy, method, "/s3//a/../%7Eb%2F?x=%20&y", body, {"Host": "example.com", "X-A": "1"})
            assert (status, r.reason, data) == (207, "Custom Reason", body or b"")
            assert r.headers.get_all("Set-Cookie") == ["a=1", "b=2"]
            seen_method, url, headers = local.seen.pop()
            assert (seen_method, url) == (method, "/s3//a/../%7Eb%2F?x=%20&y")
            assert ("Host", "example.com") in headers and ("X-A", "1") in headers
        assert call(proxy, "GET", "/s3x")[0] == call(proxy, "GET", "/")[0] == 404
        assert not local.seen


def test_connection_is_reused(local):
    with running_proxy(local.url) as proxy:
        c = http.client.HTTPConnection("127.0.0.1", proxy.server_port, timeout=15)
        c.connect()
        first = c.sock
        for i in range(5):
            c.request("PUT", "/s3/x", body=b"%d" % i)
            assert c.getresponse().read() == b"%d" % i
        assert c.sock is first


def test_queued_until_client_connects(local):
    with running_proxy(local.url, client=False) as proxy:
        results = []
        threads = [threading.Thread(target=lambda i=i: results.append(call(proxy, "PUT", f"/s3/{i}", b"%d" % i)[1]))
                   for i in range(30)]
        for t in threads:
            t.start()
        time.sleep(0.5)
        assert not results and len(proxy.storage.queries) == 30
        proxy.start_client()
        for t in threads:
            t.join(15)
        assert sorted(results) == sorted(b"%d" % i for i in range(30))
        assert not proxy.storage.queries


def test_no_client(local):
    with running_proxy(local.url, client=False, pickup_timeout=0.3, max_pending=1) as proxy:
        status, body, _ = call(proxy, "PUT", "/s3/x", b"d")
        assert status == 503 and b"not connected" in body


def test_abandoned_query_is_not_executed(local):
    with running_proxy(local.url, client=False) as proxy:
        with socket.create_connection(("127.0.0.1", proxy.server_port)) as c:
            c.sendall(b"DELETE /s3/x HTTP/1.1\r\nHost: x\r\n\r\n")
            time.sleep(0.3)
        proxy.start_client()
        time.sleep(0.5)
        assert not local.seen and not proxy.storage.queries


def test_secret(local):
    with running_proxy(local.url, secret="wrong", pickup_timeout=0.5) as proxy:
        assert call(proxy, "GET", "/s3/x")[0] == 503
        for auth in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": "Bearer \xff"}):
            assert call(proxy, "POST", "/_proxy/poll", headers=auth)[0] == 401
        status, body, _ = call(proxy, "POST", "/_proxy/poll", headers={"Authorization": f"Bearer {SECRET}"})
        assert (status, json.loads(body)) == (200, [])


def test_local_server_down(local):
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    with running_proxy(f"http://127.0.0.1:{port}") as proxy:
        assert call(proxy, "PUT", "/s3/x", b"d" * 100000)[0] == 502


def test_client_that_never_answers(local):
    with running_proxy(local.url, client=False, timeout=0.5) as proxy:
        result = []
        t = threading.Thread(target=lambda: result.append(call(proxy, "GET", "/s3/x")[0]))
        t.start()
        time.sleep(0.2)
        assert len(proxy.storage.take(5)) == 1
        t.join(10)
        assert result == [504]


def test_truncated_response_is_noticed(local):
    with running_proxy(local.url) as proxy:
        with pytest.raises(http.client.IncompleteRead):
            call(proxy, "GET", "/s3/truncated")


def test_response_is_streamed(local):
    with running_proxy(local.url) as proxy:
        c = http.client.HTTPConnection("127.0.0.1", proxy.server_port, timeout=5)
        c.request("GET", "/s3/slow")
        r = c.getresponse()
        assert r.read1() == b"first"
        local.gate.set()
        assert r.read() == b"last"


def test_early_refusal_of_a_large_body(local):
    with running_proxy(local.url) as proxy:
        with socket.create_connection(("127.0.0.1", proxy.server_port), timeout=10) as c:
            c.sendall(b"PUT /s3/refuse HTTP/1.1\r\nHost: x\r\nContent-Length: 999999999\r\n\r\n" + b"x" * 1000)
            assert c.recv(65536).startswith(b"HTTP/1.1 403")
        assert call(proxy, "GET", "/s3/x")[0] == 207


def test_malformed_framing(local):
    with running_proxy(local.url) as proxy:
        for head in (b"Content-Length: 1\r\nTransfer-Encoding: chunked", b"Content-Length: 1\r\nContent-Length: 2",
                     b"Content-Length: -1", b"Transfer-Encoding: chunked\r\n\r\nzz"):
            with socket.create_connection(("127.0.0.1", proxy.server_port), timeout=10) as c:
                c.sendall(b"POST /s3/x HTTP/1.1\r\nHost: x\r\n" + head + b"\r\n\r\n")
                assert c.recv(65536).startswith(b"HTTP/1.1 400"), head


def test_expect_100_continue(local):
    """The local handler sends "100 Continue" at once; the body must follow it."""
    with running_proxy(local.url) as proxy:
        with socket.create_connection(("127.0.0.1", proxy.server_port), timeout=10) as c:
            c.sendall(b"PUT /s3/x HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n")
            assert c.recv(65536) == b"HTTP/1.1 100 Continue\r\n\r\n"
            c.sendall(b"data")
            reply = b""
            while not reply.endswith(b"data"):
                reply += c.recv(65536)
            assert reply.startswith(b"HTTP/1.1 207")
