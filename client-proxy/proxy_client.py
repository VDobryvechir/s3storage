"""Local side of the proxy: python proxy_client.py [path/to/.env]

Asks the proxy server for queries, executes them against the local server
(PROXY_TARGET) and sends the responses back. Only outgoing connections are made.
"""
import http.client
import json
import logging
import os
import re
import select
import socket
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

log = logging.getLogger("proxy")

CHUNK = 256 * 1024
POLL_TIMEOUT = 30
CONTINUE_TIMEOUT = 1    # seconds to wait for "100 Continue" before sending the body anyway
MAX_INTERIM = 16 * 1024
FAILURES = (OSError, http.client.HTTPException, ValueError)


# ------------------------------------------------------------------ settings

def read_env_file(path):
    values = {}
    if Path(path).is_file():
        for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
            name, separator, value = line.strip().partition("=")
            if separator and not name.startswith("#"):
                values[name.strip()] = value.strip().strip("\"'")
    return values


def parse_origin(name, text):
    url = urlsplit(text)
    if url.scheme not in ("http", "https") or not url.hostname or url.path.strip("/") or url.query:
        raise SystemExit(f"{name} must look like http://host:port, without a path")
    return url


@dataclass
class Config:
    server: str                 # the proxy server
    target: str                 # the local server that executes the queries
    secret: str = field(repr=False)
    poll_interval: float = 5
    busy_interval: float = 0.2
    workers: int = 16
    timeout: float = 300
    log_level: str = "INFO"

    @classmethod
    def load(cls, env_file):
        env = {**read_env_file(env_file), **os.environ}

        def get(name, default=""):
            return env.get(name, "").strip() or default

        missing = [n for n in ("PROXY_SERVER", "PROXY_TARGET", "PROXY_SECRET") if not get(n)]
        if missing:
            raise SystemExit(f"Missing settings: {', '.join(missing)} (see .env.example)")
        config = cls(
            server=get("PROXY_SERVER"), target=get("PROXY_TARGET"), secret=get("PROXY_SECRET"),
            poll_interval=float(get("PROXY_POLL_INTERVAL", cls.poll_interval)),
            busy_interval=float(get("PROXY_BUSY_INTERVAL", cls.busy_interval)),
            workers=int(get("PROXY_WORKERS", cls.workers)),
            timeout=float(get("PROXY_TIMEOUT", cls.timeout)),
            log_level=get("PROXY_LOG_LEVEL", cls.log_level).upper(),
        )
        if config.poll_interval <= 0 or config.busy_interval <= 0 or config.workers < 1:
            raise SystemExit("PROXY_POLL_INTERVAL, PROXY_BUSY_INTERVAL and PROXY_WORKERS must be positive")
        return config


# -------------------------------------------------------------------- client

def connect(url, timeout):
    kind = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    return kind(url.hostname, url.port, timeout=timeout)


def pieces(response):
    """Body of a response, as it arrives. Raises if it is incomplete."""
    expected, size = response.length, 0
    while data := response.read1(CHUNK):
        size += len(data)
        yield data
    if expected is not None and size != expected:
        raise http.client.IncompleteRead(b"", expected - size)


def response_started(sock, wait=0):
    """Whether a final response (or a disconnect) is waiting to be read, after up to
    `wait` seconds. Removes "100 Continue", which ends the wait."""
    try:
        while select.select([sock], [], [], wait)[0]:
            data = sock.recv(MAX_INTERIM, socket.MSG_PEEK)
            if not re.match(rb"HTTP/1\.1 100\b", data):
                if data and len(data) < 12 and b"HTTP/1.1 100".startswith(data):
                    time.sleep(0.01)    # only a part of the status line is here
                    continue
                return True
            end = data.find(b"\r\n\r\n")
            if end >= 0:
                sock.recv(end + 4)
                wait = 0
            elif len(data) == MAX_INTERIM:
                return True
            else:
                time.sleep(0.01)
    except OSError:
        return True
    return False


class Client:
    def __init__(self, config):
        self.config = config
        self.server = parse_origin("PROXY_SERVER", config.server)
        self.target = parse_origin("PROXY_TARGET", config.target)
        self.auth = {"Authorization": f"Bearer {config.secret}"}
        self.slots = threading.Semaphore(config.workers)
        self.stopped = False
        self.poll_connection = None
        self.connected = None

    # --------------------------------------------------------------- polling

    def run(self):
        last_work = float("-inf")
        while not self.stopped:
            free = 0
            while free < self.config.workers and self.slots.acquire(blocking=False):
                free += 1
            queries = self.poll(free) if free else []
            for query in queries:
                threading.Thread(target=self.process, args=(query,), daemon=True).start()
            for _ in range(free - len(queries)):
                self.slots.release()
            # Callers often send the next request right after a response, so look
            # more often until there has been nothing to do for a whole interval.
            now = time.monotonic()
            if queries or not free:
                last_work = now
            busy = now - last_work < self.config.poll_interval
            time.sleep(min(self.config.busy_interval, self.config.poll_interval) if busy else self.config.poll_interval)

    def poll(self, limit):
        try:
            if self.poll_connection is None:
                self.poll_connection = connect(self.server, POLL_TIMEOUT)
            self.poll_connection.request("POST", f"/_proxy/poll?limit={limit}", headers={**self.auth, "Content-Length": "0"})
            response = self.poll_connection.getresponse()
            data = response.read()
            if response.status == 401:
                raise ValueError("the server does not accept PROXY_SECRET")
            if response.status != 200:
                raise ValueError(f"unexpected status {response.status}")
            queries = json.loads(data)
        except FAILURES as e:
            if self.poll_connection:
                self.poll_connection.close()
            self.poll_connection = None
            if self.connected is not False:
                log.error("Cannot get queries from %s: %s. Retrying.", self.config.server, e or type(e).__name__)
            self.connected = False
            return []
        if not self.connected:
            log.info("Connected to %s", self.config.server)
        self.connected = True
        return queries

    # --------------------------------------------------------------- queries

    def process(self, query):
        name = f"{query['method']} {query['url'].partition('?')[0]}"
        started = time.monotonic()
        local = connect(self.target, self.config.timeout)
        try:
            try:
                response = self.execute(local, query)
            except FAILURES as e:
                log.warning("%s failed: %s", name, e or type(e).__name__)
                body = (b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>BadGateway</Code>'
                        b'<Message>The proxy client could not execute the request</Message></Error>')
                status, headers = 502, [("Content-Type", "application/xml"), ("Content-Length", str(len(body)))]
                self.respond(query, status, "Bad Gateway", headers, [body])
            else:
                status = response.status
                self.respond(query, status, response.reason, response.getheaders(), pieces(response))
            log.info("%s -> %s (%.2fs)", name, status, time.monotonic() - started)
        except FAILURES as e:
            # Closing the connection to the server makes it abort the caller's too.
            log.warning("%s: response not delivered: %s", name, e or type(e).__name__)
        except Exception:
            log.exception("%s failed", name)
        finally:
            local.close()
            self.slots.release()

    def execute(self, local, query):
        """Send the query to the local server exactly as the caller made it: S3
        signatures cover the path, the Host header and others."""
        local.putrequest(query["method"], query["url"], skip_host=True, skip_accept_encoding=True)
        # With TLS a readable socket does not imply a response, so it cannot be watched.
        watch, expect = self.target.scheme == "http", False
        for name, value in query["headers"]:
            if name.lower() == "expect":
                if not watch:
                    continue
                expect = True
            local.putheader(name, value)
        chunked = query["body"] == "chunked"
        if chunked:
            local.putheader("Transfer-Encoding", "chunked")
        local.endheaders()
        # A server may answer before the end of the body, for example to refuse it.
        if query["body"] and not (expect and response_started(local.sock, CONTINUE_TIMEOUT)):
            self.send_body(local, query, chunked, watch)
        return local.getresponse()

    def send_body(self, local, query, chunked, watch):
        remote = connect(self.server, self.config.timeout)
        try:
            remote.request("GET", f"/_proxy/{query['id']}/body", headers=self.auth)
            source = remote.getresponse()
            if source.status != 200:
                raise ValueError(f"request body is not available ({source.status})")
            for data in pieces(source):
                if watch and response_started(local.sock):
                    return
                try:
                    local.send(b"%x\r\n%s\r\n" % (len(data), data) if chunked else data)
                except OSError:
                    return      # there may still be a response to read
            if chunked:
                local.send(b"0\r\n\r\n")
        finally:
            remote.close()

    def respond(self, query, status, reason, headers, body):
        headers = [(k, re.sub(r"[\r\n\0]+", " ", v)) for k, v in headers]

        def content():
            yield json.dumps({"status": status, "reason": reason, "headers": headers}).encode() + b"\n"
            yield from body

        remote = connect(self.server, self.config.timeout)
        try:
            remote.request("POST", f"/_proxy/{query['id']}/response", body=content(),
                           headers={**self.auth, "Transfer-Encoding": "chunked"}, encode_chunked=True)
            result = remote.getresponse()
            result.read()
            if result.status != 204:
                raise ValueError("the caller is gone" if result.status == 410 else f"status {result.status}")
        finally:
            remote.close()


def main():
    config = Config.load(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).with_name(".env"))
    logging.basicConfig(level=config.log_level, format="%(asctime)s %(levelname)s %(message)s")
    client = Client(config)
    if client.server.scheme == "http" and client.server.hostname not in ("localhost", "127.0.0.1", "::1"):
        log.warning("PROXY_SERVER is not https: the secret and all data can be read on the network")
    log.info("Executing queries from %s at %s", config.server, config.target)
    try:
        client.run()
    except KeyboardInterrupt:
        log.info("Stopping")


if __name__ == "__main__":
    main()
