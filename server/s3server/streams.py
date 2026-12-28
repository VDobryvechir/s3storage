"""Request body readers. Everything is streamed; nothing is held in memory."""
import hashlib

from .auth import signatures_equal
from .errors import S3Error

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
MAX_LINE = 16 * 1024


class HttpBody:
    """Raw HTTP/1.1 body: Content-Length or Transfer-Encoding: chunked."""

    def __init__(self, rfile, headers, send_continue):
        self.rfile = rfile
        self.send_continue = send_continue  # callable, or None if not requested
        self.chunked = False
        encoding = headers.get("Transfer-Encoding", "").strip().lower()
        lengths = set(headers.get_all("Content-Length") or [])
        if encoding and encoding != "identity":
            if encoding != "chunked" or lengths:
                raise S3Error("InvalidRequest", "Unsupported Transfer-Encoding")
            self.chunked, self.remaining, self.done = True, 0, False
            self.declared = True
        else:
            text = lengths.pop() if lengths else "0"
            if lengths or not (text.isascii() and text.isdigit()):
                raise S3Error("InvalidRequest", "Invalid Content-Length")
            self.remaining = int(text)
            self.done = self.remaining == 0
            self.declared = headers.get("Content-Length") is not None

    def _start(self):
        if self.send_continue:
            self.send_continue()
            self.send_continue = None

    def _http_line(self):
        line = self.rfile.readline(MAX_LINE)
        if not line.endswith(b"\n"):
            raise S3Error("IncompleteBody")
        return line.strip()

    def _next_chunk(self):
        try:
            self.remaining = int(self._http_line().split(b";")[0], 16)
        except ValueError:
            raise S3Error("IncompleteBody", "Malformed chunked encoding") from None
        if self.remaining < 0:
            raise S3Error("IncompleteBody", "Malformed chunked encoding")
        if self.remaining == 0:
            while self._http_line():
                pass
            self.done = True

    def _take(self, method, size):
        if self.done:
            return b""
        self._start()
        if self.chunked and self.remaining == 0:
            self._next_chunk()
            if self.done:
                return b""
        data = method(min(size, self.remaining))
        if not data:
            raise S3Error("IncompleteBody")
        self.remaining -= len(data)
        if self.remaining == 0:
            if self.chunked:
                self._http_line()
            else:
                self.done = True
        return data

    def read(self, size):
        """Up to `size` bytes; b"" only at the end of the body."""
        return self._take(self.rfile.read, size)

    def readline(self):
        line = b""
        while not line.endswith(b"\n") and len(line) < MAX_LINE:
            piece = self._take(self.rfile.readline, MAX_LINE - len(line))
            if not piece:
                break
            line += piece
        return line


class AwsChunkedBody:
    """`aws-chunked` content encoding, with optional chunk signatures and trailers."""

    def __init__(self, raw, context):
        self.raw, self.context = raw, context
        self.signed = context.payload_hash.startswith("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
        self.previous = context.signature
        self.remaining = 0
        self.done = False
        self.trailers = {}

    def _check(self, kind, signature, *lines):
        expected = self.context.sign(f"AWS4-HMAC-SHA256-{kind}", self.context.amz_date,
                                     self.context.scope, self.previous, *lines)
        if not signatures_equal(expected, signature):
            raise S3Error("SignatureDoesNotMatch", "Chunk signature does not match")
        self.previous = expected

    def _check_chunk(self):
        if self.signed:
            self._check("PAYLOAD", self.signature, EMPTY_SHA256, self.hash.hexdigest())

    def _header(self):
        size, _, extension = self.raw.readline().strip().partition(b";")
        try:
            self.remaining = int(size, 16)
        except ValueError:
            raise S3Error("IncompleteBody", "Malformed aws-chunked encoding") from None
        if self.remaining < 0:
            raise S3Error("IncompleteBody", "Malformed aws-chunked encoding")
        self.signature = extension.partition(b"=")[2].decode("latin-1")
        self.hash = hashlib.sha256()

    def _finish(self):
        self._check_chunk()
        canonical, signature = "", ""
        while line := self.raw.readline().strip():
            name, _, value = line.decode("latin-1").partition(":")
            name, value = name.strip().lower(), value.strip()
            if name == "x-amz-trailer-signature":
                signature = value
            else:
                self.trailers[name] = value
                canonical += f"{name}:{value}\n"
        if self.signed and self.context.payload_hash.endswith("-TRAILER"):
            self._check("TRAILER", signature, hashlib.sha256(canonical.encode("latin-1")).hexdigest())
        while self.raw.read(MAX_LINE):
            pass
        self.done = True

    def read(self, size):
        if self.done:
            return b""
        if self.remaining == 0:
            self._header()
            if self.remaining == 0:
                self._finish()
                return b""
        data = self.raw.read(min(size, self.remaining))
        if not data:
            raise S3Error("IncompleteBody")
        self.remaining -= len(data)
        if self.signed:
            self.hash.update(data)
        if self.remaining == 0:
            if self.raw.readline().strip():
                raise S3Error("IncompleteBody", "Malformed aws-chunked encoding")
            self._check_chunk()
        return data


class FormFile:
    """The file part of a multipart/form-data body: reads up to the boundary."""

    def __init__(self, raw, boundary):
        self.raw, self.marker, self.buffer = raw, b"\r\n--" + boundary, b""
        self.done = False

    def read(self, size):
        if self.done:
            return b""
        while True:
            index = self.buffer.find(self.marker)
            if index >= 0:
                if index > size:
                    break
                data, self.buffer, self.done = self.buffer[:index], b"", True
                while self.raw.read(MAX_LINE):
                    pass
                return data
            if len(self.buffer) > len(self.marker) + size:
                break
            more = self.raw.read(size)
            if not more:
                raise S3Error("MalformedPOSTRequest")
            self.buffer += more
        data, self.buffer = self.buffer[:size], self.buffer[size:]
        return data
