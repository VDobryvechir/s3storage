"""Public side of the proxy: python proxy_server.py [path/to/.env]

Requests below PROXY_ROUTE are queued until the proxy client, which runs next to
the real server, collects them and delivers the responses. Bodies are streamed
in both directions; they are never held in memory or on disk.

Interface for the proxy client (authenticated with PROXY_SECRET):
  POST /_proxy/poll?limit=N     -> JSON list of {id, method, url, headers, body}
  GET  /_proxy/<id>/body        -> body of the query, if "body" is not null
  POST /_proxy/<id>/response    <- a line of JSON {status, reason, headers}, then the body
"""
import hmac
import json
import logging
import os
import re
import secrets
import select
import socket
import socketserver
import sys
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

log = logging.getLogger("proxy")

CONTROL = "/_proxy/"
CHUNK = 256 * 1024
MAX_LINE = 16 * 1024
MAX_HEAD = 1024 * 1024
# These describe one connection, not the message, so they are not forwarded.
HOP_BY_HOP = {"connection", "keep-alive", "proxy-connection", "transfer-encoding", "te", "trailer", "upgrade"}


# ------------------------------------------------------------------ settings

def read_env_file(path):
    values = {}
    if Path(path).is_file():
        for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
            name, separator, value = line.strip().partition("=")
            if separator and not name.startswith("#"):
                values[name.strip()] = value.strip().strip("\"'")
    return values


@dataclass
class Config:
    secret: str = field(repr=False)
    host: str = "127.0.0.1"
    port: int = 8080
    route: str = "/s3"          # without trailing slash; "" means everything
    pickup_timeout: float = 30
    timeout: float = 300
    max_pending: int = 500
    log_level: str = "INFO"

    @classmethod
    def load(cls, env_file):
        env = {**read_env_file(env_file), **os.environ}

        def get(name, default):
            return env.get(name, "").strip() or default

        if not get("PROXY_SECRET", ""):
            raise SystemExit("Missing setting: PROXY_SECRET (see .env.example)")
        route = env.get("PROXY_ROUTE", "s3").strip().strip("/")
        return cls(
            secret=get("PROXY_SECRET", ""),
            host=get("PROXY_HOST", cls.host),
            port=int(get("PROXY_PORT", cls.port)),
            route=f"/{route}" if route else "",
            pickup_timeout=float(get("PROXY_PICKUP_TIMEOUT", cls.pickup_timeout)),
            timeout=float(get("PROXY_TIMEOUT", cls.timeout)),
            max_pending=int(get("PROXY_MAX_PENDING", cls.max_pending)),
            log_level=get("PROXY_LOG_LEVEL", cls.log_level).upper(),
        )


# -------------------------------------------------------------------- bodies

class BadBody(Exception):
    """The peer sent a malformed or truncated body."""


class Body:
    """Reads an HTTP/1.1 request body: Content-Length or chunked."""

    def __init__(self, rfile, headers):
        self.rfile = rfile
        encoding = headers.get("Transfer-Encoding", "").strip().lower()
        lengths = set(headers.get_all("Content-Length") or [])
        self.chunked = bool(encoding)
        self.remaining = 0
        if self.chunked:
            if encoding != "chunked" or lengths:
                raise BadBody("Unsupported Transfer-Encoding")
            self.done = False
        else:
            text = lengths.pop() if lengths else "0"
            if lengths or not (text.isascii() and text.isdigit()):
                raise BadBody("Invalid Content-Length")
            self.remaining = int(text)
            self.done = self.remaining == 0

    def _line(self):
        line = self.rfile.readline(MAX_LINE)
        if not line.endswith(b"\n"):
            raise BadBody("Incomplete body")
        return line.strip()

    def _take(self, method, size):
        if self.done:
            return b""
        if self.chunked and self.remaining == 0:
            size_text = self._line().split(b";")[0].strip()
            if not re.fullmatch(rb"[0-9a-fA-F]{1,16}", size_text):
                raise BadBody("Malformed chunked encoding")
            self.remaining = int(size_text, 16)
            if self.remaining == 0:
                while self._line():
                    pass
                self.done = True
                return b""
        data = method(min(size, self.remaining))
        if not data:
            raise BadBody("Incomplete body")
        self.remaining -= len(data)
        if self.remaining == 0:
            if self.chunked:
                if self._line():
                    raise BadBody("Malformed chunked encoding")
            else:
                self.done = True
        return data

    def read(self):
        """The next piece, as soon as something is available; b"" at the end."""
        return self._take(self.rfile.read1, CHUNK)

    def readline(self, limit):
        line = b""
        while not line.endswith(b"\n"):
            piece = self._take(self.rfile.readline, limit - len(line)) if len(line) < limit else b""
            if not piece:
                raise BadBody("Incomplete line")
            line += piece
        return line


def http_chunk(data):
    return b"%x\r\n%s\r\n" % (len(data), data)


# ------------------------------------------------------------- query storage

QUEUED, TAKEN, RESPONDING, FINISHED = "queued", "taken", "responding", "finished"


class Query:
    """A public request. The thread that received it sleeps in `wait` while the
    threads serving the proxy client read and write its connection."""

    def __init__(self, handler, body, expect):
        self.id = secrets.token_urlsafe(16)
        self.handler, self.body = handler, body
        self.expect = expect                # the caller waits for "100 Continue"
        self.changed = threading.Condition()
        self.body_lock = threading.Lock()   # held while the body is being read
        self.state = QUEUED
        self.active = time.monotonic()
        self.error = None                   # (status, code, message) to answer

    def describe(self):
        h = self.handler
        return {"id": self.id, "method": h.command, "url": h.target,
                "headers": [(k, v) for k, v in h.headers.items() if k.lower() not in HOP_BY_HOP],
                "body": None if self.body.done else "chunked" if self.body.chunked else "sized"}

    def move(self, old, new):
        with self.changed:
            if self.state != old:
                return False
            self.state, self.active = new, time.monotonic()
            self.changed.notify_all()
            return True

    def finish(self, error=None):
        """End the query. An error can only be sent if no response has started."""
        with self.changed:
            if self.state == FINISHED:
                return
            self.error = error if self.state != RESPONDING else None
            self.state = FINISHED
            self.changed.notify_all()

    def touch(self):
        self.active = time.monotonic()

    def send_continue(self):
        """Ask the caller for the body. False if the response has already started."""
        with self.changed:
            if self.expect:
                if self.state != TAKEN:
                    return False
                self.handler.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                self.expect = False
            return True

    def caller_gone(self):
        try:
            connection = self.handler.connection
            if not select.select([connection], [], [], 0)[0]:
                return False
            return not connection.recv(1, socket.MSG_PEEK)
        except (OSError, ValueError):
            return True

    def wait(self, config):
        with self.changed:
            while self.state != FINISHED:
                if self.state == RESPONDING:
                    self.changed.wait()     # its thread has socket timeouts and always finishes
                    continue
                queued = self.state == QUEUED
                left = self.active + (config.pickup_timeout if queued else config.timeout) - time.monotonic()
                if left > 0:
                    self.changed.wait(left)
                elif queued:
                    self.finish((503, "ServiceUnavailable", "The proxy client is not connected"))
                else:
                    self.finish((504, "GatewayTimeout", "The proxy client did not answer in time"))


class QueryStorage:
    def __init__(self, limit):
        self.limit, self.queries, self.lock = limit, {}, threading.Lock()

    def add(self, query):
        with self.lock:
            if len(self.queries) >= self.limit:
                return False
            self.queries[query.id] = query
            return True

    def remove(self, query):
        with self.lock:
            self.queries.pop(query.id, None)

    def get(self, query_id):
        with self.lock:
            return self.queries.get(query_id)

    def take(self, limit):
        """Oldest queued queries. Each query is handed out once."""
        with self.lock:
            queries = list(self.queries.values())
        taken = []
        for query in queries:
            if len(taken) >= limit:
                break
            if query.state != QUEUED:
                continue
            if query.caller_gone():     # do not execute what nobody waits for
                query.finish()
            elif query.move(QUEUED, TAKEN):
                taken.append(query)
        return taken


# ---------------------------------------------------------------------- HTTP

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    rbufsize = CHUNK
    disable_nagle_algorithm = True

    def setup(self):
        self.timeout = self.server.config.timeout
        super().setup()

    def log_message(self, format, *args):
        log.debug("%s %s", self.address_string(), format % args)

    def handle(self):
        try:
            super().handle()
        except OSError as e:
            log.debug("Connection lost: %s", e)

    def handle_expect_100(self):
        return True     # answered when the proxy client asks for the body

    def do_GET(self):
        # self.path has leading slashes collapsed, which would break S3 signatures.
        target = self.requestline.split()[1]
        if not target.startswith("/"):
            target = re.sub(r"^https?://[^/?]*", "", target, flags=re.I)
            target = target if target.startswith("/") else "/" + target
        self.target = target
        path, route = target.partition("?")[0], self.server.config.route
        try:
            body = Body(self.rfile, self.headers)
        except BadBody as e:
            return self.fail(400, "InvalidRequest", str(e))
        if path.startswith(CONTROL):
            self.control(path[len(CONTROL):], body)
        elif not target.isascii():
            self.fail(400, "InvalidURI", "The URL must be percent-encoded")
        elif path == route or path.startswith(route + "/"):
            self.enqueue(body)
        else:
            self.fail(404, "NotFound", "Nothing is served at this address")

    do_HEAD = do_PUT = do_POST = do_DELETE = do_OPTIONS = do_PATCH = do_GET

    def reply(self, status, content=b"", content_type="application/json", close=False):
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
        if close:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(content)

    def fail(self, status, code, message):
        """An error of the proxy itself, in the format S3 clients understand."""
        self.reply(status, f'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>{code}</Code>'
                           f'<Message>{message}</Message></Error>'.encode(), "application/xml", close=True)

    # ------------------------------------------------------- public requests

    def enqueue(self, body):
        expect = self.headers.get("Expect", "").lower() == "100-continue"
        query = Query(self, body, expect)
        storage = self.server.storage
        if not storage.add(query):
            self.fail(503, "SlowDown", "Too many requests are waiting")
            return self.drain(query)
        started = time.monotonic()
        try:
            query.wait(self.server.config)
        finally:
            storage.remove(query)
        if query.error:
            log.warning("%s %s: %s", self.command, self.target.partition("?")[0], query.error[2])
            self.fail(*query.error)
        log.debug("%s %s took %.2fs", self.command, self.target.partition("?")[0], time.monotonic() - started)
        if not body.done:
            self.close_connection = True
            self.drain(query)

    def drain(self, query):
        """Read what the caller is still sending, so that it sees our response
        instead of a connection reset."""
        if query.expect or not query.body_lock.acquire(timeout=5):
            return
        try:
            self.connection.settimeout(5)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and query.body.read():
                pass
        except (BadBody, OSError):
            pass
        finally:
            query.body_lock.release()

    # ---------------------------------------------------------- proxy client

    def control(self, path, body):
        expected = f"Bearer {self.server.config.secret}".encode()
        given = self.headers.get("Authorization", "").encode("latin-1", "replace")
        if not hmac.compare_digest(expected, given):
            log.warning("Proxy client at %s sent a wrong secret", self.address_string())
            return self.fail(401, "AccessDenied", "Wrong secret")
        if path == "poll" and self.command == "POST":
            return self.poll(body)
        query_id, _, action = path.partition("/")
        handler = {("GET", "body"): self.send_body, ("POST", "response"): self.receive_response}.get((self.command, action))
        if not handler:
            return self.fail(404, "NotFound", "Unknown operation")
        query = self.server.storage.get(query_id)
        if not query:
            return self.fail(410, "Gone", "The query is no longer waiting")
        handler(query, body)

    def poll(self, body):
        while body.read():
            pass
        limit = parse_qs(self.target.partition("?")[2]).get("limit", ["1"])[0]
        queries = self.server.storage.take(int(limit) if limit.isascii() and limit.isdigit() else 1)
        try:
            self.reply(200, json.dumps([q.describe() for q in queries]).encode())
        except OSError:
            for query in queries:
                query.move(TAKEN, QUEUED)
            raise

    def send_body(self, query, _):
        """Copy the body from the caller to the proxy client."""
        with query.body_lock:
            if query.state != TAKEN:
                return self.fail(410, "Gone", "The query is no longer waiting")
            self.send_response(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.close_connection = True    # without the last chunk the client knows it is incomplete
            while query.state == TAKEN:
                try:
                    if not query.send_continue():
                        return
                    data = query.body.read()
                except BadBody as e:
                    return query.finish((400, "IncompleteBody", str(e)))
                except (OSError, ValueError) as e:
                    log.info("%s %s aborted by the caller: %s", query.handler.command,
                             query.handler.target.partition("?")[0], type(e).__name__)
                    return query.finish((400, "RequestTimeout", "The request body was not received in time"))
                query.touch()
                # If this fails the query stays: the response may come before the end of the body.
                self.wfile.write(http_chunk(data))
                if not data:
                    return

    def receive_response(self, query, body):
        """Copy the response from the proxy client to the caller."""
        try:
            head = json.loads(body.readline(MAX_HEAD))
            status, reason = int(head["status"]), str(head["reason"])
            headers = [(str(k), str(v)) for k, v in head["headers"] if k.lower() not in HOP_BY_HOP]
            if not 200 <= status <= 999 or re.search(r"[\r\n\0]", reason + "".join(k + v for k, v in headers)):
                raise ValueError("invalid status or header")
        except (BadBody, ValueError, KeyError, TypeError) as e:
            return self.fail(400, "InvalidRequest", f"Malformed response: {type(e).__name__}")
        if not query.move(TAKEN, RESPONDING):
            return self.fail(410, "Gone", "The query is no longer waiting")

        caller, complete = query.handler, False
        try:
            try:
                complete = self.copy_response(query, status, reason, headers, body)
            except BadBody as e:
                log.warning("%s %s: response is incomplete: %s", caller.command, caller.target.partition("?")[0], e)
            except OSError as e:
                log.info("%s %s: connection lost during the response: %s", caller.command,
                         caller.target.partition("?")[0], type(e).__name__)
        finally:
            if not complete:
                caller.close_connection = True      # the caller must notice the truncation
            query.finish()
        if complete:
            self.reply(204)
        else:
            self.fail(410, "Gone", "The response was not delivered")

    @staticmethod
    def copy_response(query, status, reason, headers, body):
        caller = query.handler
        length = next((int(v) for k, v in headers if k.lower() == "content-length" and v.strip().isdigit()), None)
        has_body = caller.command != "HEAD" and status not in (204, 304)
        chunked = has_body and length is None and caller.request_version != "HTTP/1.0"
        if not query.body.done or caller.request_version == "HTTP/1.0":
            caller.close_connection = True
        # The Server and Date headers are those of the real server.
        caller.send_response_only(status, reason)
        for name, value in headers:
            caller.send_header(name, value)
        if chunked:
            caller.send_header("Transfer-Encoding", "chunked")
        if caller.close_connection:
            caller.send_header("Connection", "close")
        caller.end_headers()
        sent = 0
        while data := body.read():
            if has_body:
                sent += len(data)
                if length is not None and sent > length:
                    raise BadBody("longer than its Content-Length")
                caller.wfile.write(http_chunk(data) if chunked else data)
        if chunked:
            caller.wfile.write(http_chunk(b""))
        if has_body and length is not None and sent != length:
            raise BadBody("shorter than its Content-Length")
        return True


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128
    allow_reuse_address = os.name != "nt"   # on Windows it would allow two servers on one port

    def __init__(self, config):
        self.config = config
        self.storage = QueryStorage(config.max_pending)
        if ":" in config.host:
            self.address_family = socket.AF_INET6
        super().__init__((config.host, config.port), Handler)

    def server_bind(self):
        # Skip HTTPServer.server_bind: its reverse DNS lookup can take seconds.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

    def handle_error(self, request, client_address):
        log.exception("Request from %s failed", client_address)


def main():
    config = Config.load(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).with_name(".env"))
    logging.basicConfig(level=config.log_level, format="%(asctime)s %(levelname)s %(message)s")
    server = Server(config)
    log.info("Proxying http://%s:%s%s", config.host, server.server_port, config.route or "/")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Stopping")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
