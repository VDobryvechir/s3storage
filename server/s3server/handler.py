"""HTTP front end: request parsing, dispatch and the S3 operations."""
import base64
import binascii
import hashlib
import json
import logging
import re
import socket
import threading
import time
import uuid
from calendar import timegm
from datetime import datetime, timezone
from email.message import Message
from email.utils import formatdate, parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, quote, unquote_to_bytes, urlencode

from . import auth
from .checksums import ALGORITHMS, b64, composite
from .commands import MAX_WAIT, CommandError, Commands
from .errors import NotModified, S3Error
from .storage import CHUNK, WINDOWS
from .streams import AwsChunkedBody, FormFile, HttpBody
from .xmlutil import DECLARATION, NS, Raw, document, opt, parse, x

log = logging.getLogger("s3server")

OWNER_ID = hashlib.sha256(b"s3server").hexdigest()
XSI = "http://www.w3.org/2001/XMLSchema-instance"
MAX_XML = 16 * 1024 * 1024
MAX_JSON = 16 * 1024 * 1024
EXEC = "_exec"          # not a valid bucket name
MIN_PART = 5 * 1024 * 1024
KEEPALIVE_AFTER = 10    # seconds before a slow operation starts sending whitespace
STORED_HEADERS = ("Content-Type", "Cache-Control", "Content-Disposition", "Content-Encoding",
                  "Content-Language", "Expires")

# Bucket settings that are not supported: what GET answers for an unset value.
UNSET_CONFIG = {
    "policy": "NoSuchBucketPolicy", "policyStatus": "NoSuchBucketPolicy",
    "lifecycle": "NoSuchLifecycleConfiguration", "website": "NoSuchWebsiteConfiguration",
    "encryption": "ServerSideEncryptionConfigurationNotFoundError",
    "object-lock": "ObjectLockConfigurationNotFoundError",
    "replication": "ReplicationConfigurationNotFoundError",
    "publicAccessBlock": "NoSuchPublicAccessBlockConfiguration",
}
DEFAULT_CONFIG = {
    "notification": x("NotificationConfiguration", xmlns=NS),
    "logging": x("BucketLoggingStatus", xmlns=NS),
    "accelerate": x("AccelerateConfiguration", xmlns=NS),
    "requestPayment": x("RequestPaymentConfiguration", x("Payer", "BucketOwner"), xmlns=NS),
    "ownershipControls": x("OwnershipControls", x("Rule", x("ObjectOwnership", "BucketOwnerEnforced")), xmlns=NS),
}
OTHER_BUCKET_CONFIG = {"analytics", "inventory", "metrics", "intelligent-tiering", "metadataTable", "session"}
OBJECT_UNSUPPORTED = {"legal-hold", "retention", "torrent", "restore", "select", "renameObject", "encryption"}


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(seconds * 1000) % 1000:03d}Z"


def owner(tag="Owner"):
    return x(tag, x("ID", OWNER_ID), x("DisplayName", "s3server"))


def quoted(etag):
    return f'"{etag}"'


def etag_matches(header, etag):
    tags = [t.strip().removeprefix("W/").strip('"') for t in header.split(",")]
    return "*" in tags or etag in tags


def http_date(text):
    try:
        date = parsedate_to_datetime(text)
        return timegm(date.utctimetuple())
    except (ValueError, TypeError, IndexError):
        return None


def decode(raw):
    try:
        return unquote_to_bytes(raw).decode("utf-8")
    except UnicodeDecodeError:
        raise S3Error("InvalidURI") from None


def check_key(key):
    if len(key.encode("utf-8")) > 1024:
        raise S3Error("KeyTooLongError")
    return key


def check_tags(pairs, limit=10):
    tags = dict(pairs)
    if (len(tags) != len(pairs) or len(tags) > limit
            or any(not k or len(k) > 128 or len(v) > 256 for k, v in pairs)):
        raise S3Error("InvalidTag")
    return tags


def write_condition(headers):
    """If-Match / If-None-Match on writes, evaluated atomically by the storage."""
    match, none_match = headers.get("If-Match"), headers.get("If-None-Match")
    if none_match is not None and none_match.strip() != "*":
        raise S3Error("NotImplemented", "If-None-Match only supports * for writes")

    def check(current):
        if none_match is not None and current:
            raise S3Error("PreconditionFailed")
        if match is not None:
            if current is None:
                raise S3Error("NoSuchKey")
            if not etag_matches(match, current.etag):
                raise S3Error("PreconditionFailed")
    return check


def parse_range(header, size):
    """(start, end) inclusive, or None if the header must be ignored."""
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", header.strip(), re.ASCII)
    if not match or match[0] == "bytes=-":
        return None
    first, last = match.groups()
    if not first:
        start, end = max(size - int(last), 0), size - 1
        if int(last) == 0:
            start = size
    else:
        start, end = int(first), min(int(last) if last else size - 1, size - 1)
        if last and int(last) < start:
            return None
    if start >= size:
        raise S3Error("InvalidRange", headers={"Content-Range": f"bytes */{size}"})
    return start, end


class Upload:
    """Digests of a fully received body."""

    def __init__(self, size, md5, checksums):
        self.size, self.md5, self.checksums = size, md5, checksums


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "s3server"
    timeout = 120                   # idle socket timeout
    rbufsize = 256 * 1024
    disable_nagle_algorithm = True

    # ------------------------------------------------------------- plumbing

    @property
    def config(self):
        return self.server.config

    @property
    def store(self):
        return self.server.storage

    def log_message(self, format, *args):
        log.debug("%s %s", self.address_string(), format % args)

    def handle(self):
        try:
            super().handle()
        except ConnectionError as e:
            log.debug("Connection lost: %s", e)

    def handle_expect_100(self):
        return True     # answered lazily, when the body is first read

    def do_GET(self):
        self.request_id = uuid.uuid4().hex[:16].upper()
        self.responded = False
        self.body = None
        self.params, self.query, self.bucket, self.key = [], {}, "", ""
        started = time.monotonic()
        try:
            expect = self.headers.get("Expect", "").lower() == "100-continue"
            self.body = HttpBody(self.rfile, self.headers, self._send_continue if expect else None)
            self._route()
            self._dispatch()
        except NotModified as e:
            self.respond(304, e.headers)
        except S3Error as e:
            self._fail(e)
        except (ConnectionError, TimeoutError) as e:
            log.info("%s %s aborted by client: %s", self.command, self.path, type(e).__name__)
            self.close_connection = True
        except Exception:
            log.exception("%s %s failed", self.command, self.path)
            self._fail(S3Error("InternalError"))
        log.debug("%s took %.3fs", self.request_id, time.monotonic() - started)

    do_HEAD = do_PUT = do_POST = do_DELETE = do_OPTIONS = do_GET

    def _send_continue(self):
        self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")

    def _fail(self, error):
        if self.responded:
            self.close_connection = True
            return
        self.respond(error.status, {"Content-Type": "application/xml", **error.headers},
                     document(self._error_xml(error)))

    def _error_xml(self, error):
        return x("Error", x("Code", error.code), x("Message", error.message),
                 opt("BucketName", self.bucket), opt("Key", self.key),
                 x("Resource", self.path.split("?")[0]), x("RequestId", self.request_id), x("HostId", "s3server"))

    def start(self, status, headers):
        self.responded = True
        self.send_response(status)
        self.send_header("x-amz-request-id", self.request_id)
        self.send_header("x-amz-id-2", self.request_id)
        for name, value in {**headers, **self._cors_headers()}.items():
            if value is None:
                continue
            value = re.sub(r"[\r\n\0]+", " ", str(value))
            try:
                value.encode("latin-1")
            except UnicodeEncodeError:
                value = value.encode("utf-8").decode("latin-1")
            self.send_header(name, value)
        if self.body is None or not self.body.done:
            self.close_connection = True
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()

    def respond(self, status=200, headers=None, body=b""):
        headers = dict(headers or {})
        if status not in (204, 304):
            headers.setdefault("Content-Length", len(body))
        self.start(status, headers)
        if body and self.command != "HEAD" and status not in (204, 304):
            self.wfile.write(body)
        self._drain()

    def _drain(self):
        """Read what the client is still sending, so that it sees our response
        instead of a connection reset."""
        if self.body is None or self.body.done or self.body.send_continue:
            return
        deadline, limit = time.monotonic() + 5, 64 * CHUNK
        try:
            self.connection.settimeout(5)
            while limit > 0 and time.monotonic() < deadline:
                data = self.body.read(CHUNK // 16)
                if not data:
                    break
                limit -= len(data)
        except (S3Error, OSError):
            pass

    def xml(self, root, headers=None, status=200):
        self.respond(status, {"Content-Type": "application/xml", **(headers or {})}, document(root))

    def xml_slow(self, operation):
        """Run an operation returning (xml, headers) that may take minutes. Like S3,
        answer 200 early and send whitespace so that clients do not time out."""
        result = []

        def run():
            try:
                result.append(operation())
            except S3Error as e:
                result.append(e)
            except Exception:
                log.exception("%s %s failed", self.command, self.path)
                result.append(S3Error("InternalError"))

        thread = threading.Thread(target=run)
        thread.start()
        thread.join(KEEPALIVE_AFTER if self.request_version != "HTTP/1.0" else None)
        if not thread.is_alive():
            if isinstance(result[0], S3Error):
                raise result[0]
            return self.xml(*result[0])

        def chunk(data):
            self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))

        self.start(200, {"Content-Type": "application/xml", "Transfer-Encoding": "chunked"})
        chunk(DECLARATION)
        while thread.is_alive():
            chunk(b" ")
            thread.join(KEEPALIVE_AFTER)
        root = self._error_xml(result[0]) if isinstance(result[0], S3Error) else result[0][0]
        chunk(root.encode("utf-8"))
        self.wfile.write(b"0\r\n\r\n")

    # -------------------------------------------------------------- routing

    def _route(self):
        # self.path has leading slashes collapsed, which would break signatures.
        target = self.requestline.split()[1]
        if not target.startswith("/"):
            target = re.sub(r"^https?://[^/?]*", "", target, flags=re.I) or "/"
        self.raw_path, _, query = target.partition("?")
        try:
            self.params = parse_qsl(query, keep_blank_values=True, errors="strict", max_num_fields=1000)
        except ValueError:
            raise S3Error("InvalidURI") from None
        self.query = dict(self.params)

        path, route = self.raw_path, self.config.route
        if route:
            if path != route and not path.startswith(route + "/"):
                raise S3Error("InvalidURI", f"This server only handles paths below {route}/")
            path = path[len(route):]
        path = path[1:]
        host = re.sub(r":\d+$", "", self.headers.get("Host", "").lower())
        if self.config.domain and host.endswith("." + self.config.domain):
            self.bucket, key = host[:-len(self.config.domain) - 1], path
        else:
            bucket, _, key = path.partition("/")
            self.bucket = decode(bucket)
        self.key = check_key(decode(key))

    def _dispatch(self):
        method, q = self.command, self.query
        if method == "OPTIONS":
            return self.preflight()
        if self.bucket == EXEC:
            return self.command_api()
        if (method == "POST" and self.bucket and not self.key
                and self.headers.get_content_type() == "multipart/form-data"):
            return self.post_object()   # authenticated by its signed policy

        self.signing = auth.authenticate(self.config, method, self.raw_path, self.params, self.headers)
        self._reject_unsupported_headers()

        if not self.bucket:
            operation = self.list_buckets if method == "GET" else None
        elif self.key:
            operation = self._object_operation(method, q)
        else:
            operation = self._bucket_operation(method, q)
        if operation is None:
            raise S3Error("MethodNotAllowed")
        if self.bucket and operation != self.create_bucket:
            self.store.bucket(self.bucket)      # fail before the body is transferred
        operation()

    # ------------------------------------------------------------- commands

    def command_api(self):
        """JSON API to execute commands, see README.md."""
        try:
            operation = {"": self.exec_start, "output": self.exec_output, "input": self.exec_input,
                         "kill": self.exec_kill}.get(self.key)
            if operation is None:
                raise CommandError(404, "NoSuchOperation", "Unknown operation")
            if self.command != "POST":
                raise CommandError(405, "MethodNotAllowed", "Use POST")
            if not self.config.exec_token:
                raise CommandError(403, "Disabled", "S3_EXEC_TOKEN is not set on the server")
            result = operation(self._read_json())
            status = 202 if result.get("session") else 200
        except (CommandError, S3Error) as e:
            status, result = e.status, {"error": e.code, "message": e.message}
        self.respond(status, {"Content-Type": "application/json", "Cache-Control": "no-store"},
                     json.dumps(result).encode())

    def _read_json(self):
        data = bytearray()
        while piece := self.body.read(CHUNK):
            data += piece
            if len(data) > MAX_JSON:
                raise CommandError(413, "TooLarge", "The request is too large")
        try:
            values = json.loads(data)
        except (ValueError, RecursionError):
            values = None
        if not isinstance(values, dict):
            raise CommandError(400, "InvalidRequest", "The body must be a JSON object")
        return values

    @staticmethod
    def _value(values, name, kind=str, default=None):
        value = values.get(name, default)
        if not isinstance(value, kind) or kind is not bool and isinstance(value, bool):
            raise CommandError(400, "InvalidRequest", f"'{name}' is missing or has the wrong type")
        return value

    def _wait_seconds(self, values):
        return min(max(self._value(values, "wait", (int, float), MAX_WAIT), 0), MAX_WAIT)

    def _program(self, values):
        return self.server.commands.find(self._value(values, "session"))

    def exec_start(self, values):
        if not auth.signatures_equal(self._value(values, "token"), self.config.exec_token):
            log.warning("Command with a wrong token from %s", self.address_string())
            raise CommandError(403, "AccessDenied", "Wrong token")
        folder, command = self._value(values, "cwd"), self._value(values, "command")
        return self.server.commands.execute(folder, command, self._wait_seconds(values))

    def exec_output(self, values):
        return self._program(values).wait(self._wait_seconds(values), for_output=True)

    def exec_input(self, values):
        text = self._value(values, "input", default="")
        try:
            data = base64.b64decode(self._value(values, "input_base64", default=""), validate=True)
        except ValueError:
            raise CommandError(400, "InvalidRequest", "'input_base64' is not valid") from None
        data = text.encode("utf-8", "replace") + data
        self._program(values).send(data, self._value(values, "eof", bool, False))
        return {"status": "accepted"}

    def exec_kill(self, values):
        self._program(values).kill()
        return {"status": "killed"}

    def _reject_unsupported_headers(self):
        """Never pretend that data was encrypted or locked."""
        for name in self.headers.keys():
            name = name.lower()
            if name.startswith(("x-amz-server-side-encryption", "x-amz-copy-source-server-side-encryption",
                                "x-amz-object-lock-")):
                raise S3Error("NotImplemented", f"{name} is not supported by this server")
        if self.headers.get("x-amz-bucket-object-lock-enabled", "").lower() == "true":
            raise S3Error("NotImplemented", "Object Lock is not supported by this server")

    def _bucket_operation(self, method, q):
        for name, handlers in {
            "versioning": {"GET": self.get_versioning, "PUT": self.put_versioning},
            "cors": {"GET": self.get_cors, "PUT": self.put_cors, "DELETE": self.delete_cors},
            "tagging": {"GET": self.get_bucket_tags, "PUT": self.put_bucket_tags, "DELETE": self.delete_bucket_tags},
            "acl": {"GET": self.get_acl, "PUT": self.put_acl},
            "location": {"GET": self.get_location},
            "uploads": {"GET": self.list_uploads},
            "versions": {"GET": self.list_versions},
            "delete": {"POST": self.delete_objects},
        }.items():
            if name in q:
                return handlers.get(method)
        for name in (UNSET_CONFIG.keys() | DEFAULT_CONFIG.keys() | OTHER_BUCKET_CONFIG) & q.keys():
            if method == "GET" and name in DEFAULT_CONFIG:
                return lambda: self.xml(DEFAULT_CONFIG[name])
            if method == "GET" and name in UNSET_CONFIG:
                raise S3Error(UNSET_CONFIG[name])
            raise S3Error("NotImplemented", f"Bucket setting '{name}' is not supported by this server")
        return {"GET": self.list_objects, "HEAD": self.head_bucket, "PUT": self.create_bucket,
                "DELETE": self.delete_bucket}.get(method)

    def _object_operation(self, method, q):
        for name in OBJECT_UNSUPPORTED & q.keys():
            raise S3Error("NotImplemented", f"'{name}' is not supported by this server")
        if "uploadId" in q:
            copy = "x-amz-copy-source" in self.headers
            return {"GET": self.list_parts, "POST": self.complete_upload, "DELETE": self.abort_upload,
                    "PUT": self.upload_part_copy if copy else self.upload_part}.get(method)
        for name, handlers in {
            "uploads": {"POST": self.create_upload},
            "tagging": {"GET": self.get_tags, "PUT": self.put_tags, "DELETE": self.delete_tags},
            "acl": {"GET": self.get_acl, "PUT": self.put_acl},
            "attributes": {"GET": self.get_attributes},
        }.items():
            if name in q:
                return handlers.get(method)
        if method == "PUT" and "x-amz-write-offset-bytes" in self.headers:
            raise S3Error("NotImplemented", "Appending to objects is not supported by this server")
        copy = "x-amz-copy-source" in self.headers
        return {"GET": self.get_object, "HEAD": self.get_object, "DELETE": self.delete_object,
                "PUT": self.copy_object if copy else self.put_object}.get(method)

    # --------------------------------------------------------------- bodies

    def _checksum_algorithms(self):
        names = [n[len("x-amz-checksum-"):] for n in map(str.lower, self.headers.keys())
                 if n.startswith("x-amz-checksum-")]
        names += [t.strip()[len("x-amz-checksum-"):] for t in self.headers.get("x-amz-trailer", "").lower().split(",")
                  if t.strip().startswith("x-amz-checksum-")]
        names.append(self.headers.get("x-amz-sdk-checksum-algorithm", ""))
        return {n.upper() for n in names} & ALGORITHMS.keys()

    def receive(self, write, limit=None, algorithms=()):
        """Stream the request body into `write`, verifying every declared digest."""
        headers, payload_hash = self.headers, self.signing.payload_hash
        source = self.body
        if payload_hash.startswith("STREAMING-"):
            if payload_hash not in ("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                                    "STREAMING-UNSIGNED-PAYLOAD-TRAILER"):
                raise S3Error("NotImplemented", f"{payload_hash} is not supported by this server")
            source = AwsChunkedBody(self.body, self.signing)
        hashers = {name: ALGORITHMS[name]() for name in self._checksum_algorithms() | set(algorithms)}
        md5 = hashlib.md5(usedforsecurity=False)
        sha256 = hashlib.sha256() if re.fullmatch("[0-9a-f]{64}", payload_hash) else None
        if sha256 is None and payload_hash != "UNSIGNED-PAYLOAD" and source is self.body:
            raise S3Error("InvalidArgument", "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, a STREAMING value or a SHA256")
        sinks = [md5, *hashers.values()] + ([sha256] if sha256 else [])
        size = 0
        while data := source.read(CHUNK):
            size += len(data)
            if limit is not None and size > limit:
                raise S3Error("EntityTooLarge")
            for sink in sinks:
                sink.update(data)
            write(data)

        declared = headers.get("x-amz-decoded-content-length")
        if source is not self.body and declared is not None and declared.strip() != str(size):
            raise S3Error("IncompleteBody")
        if sha256 and sha256.hexdigest() != payload_hash:
            raise S3Error("XAmzContentSHA256Mismatch")
        expected = headers.get("Content-MD5")
        if expected is not None:
            try:
                valid = len(base64.b64decode(expected, validate=True)) == 16
            except binascii.Error:
                valid = False
            if not valid:
                raise S3Error("InvalidDigest")
            if expected.strip() != b64(md5.digest()):
                raise S3Error("BadDigest")
        checksums = {name: b64(h.digest()) for name, h in hashers.items()}
        trailers = getattr(source, "trailers", {})
        for name, value in checksums.items():
            header = f"x-amz-checksum-{name.lower()}"
            expected = headers.get(header) or trailers.get(header)
            if expected is None and header in headers.get("x-amz-trailer", "").lower():
                raise S3Error("InvalidRequest", f"Trailer {header} is missing")
            if expected is not None and expected.strip() != value:
                raise S3Error("BadDigest", f"The {name} you specified did not match the calculated checksum.")
        return Upload(size, md5.hexdigest(), checksums)

    def receive_file(self, f, algorithms=()):
        if not self.body.declared:
            raise S3Error("MissingContentLength")
        upload = self.receive(f.write, algorithms=algorithms)
        if f.tell() != upload.size:
            raise OSError("Short write, is the disk full?")
        self.store.seal(f)
        return upload

    def receive_xml(self, root_tag):
        data = bytearray()
        self.receive(data.extend, limit=MAX_XML)
        return parse(bytes(data), root_tag), bytes(data)

    def int_param(self, name, default, maximum=None, minimum=0):
        text = self.query.get(name)
        if text is None or text == "":
            return default
        if not (text.isascii() and text.isdigit()) or int(text) < minimum:
            raise S3Error("InvalidArgument", f"Invalid value for {name}")
        return min(int(text), maximum) if maximum is not None else int(text)

    # ----------------------------------------------------------------- CORS

    def _cors_rule(self, method, request_headers=()):
        origin = self.headers.get("Origin")
        if not origin or not self.bucket:
            return None
        try:
            rules = json.loads(self.store.bucket(self.bucket)["cors"] or "{}").get("rules", [])
        except S3Error:
            return None

        def matches(pattern, value):
            head, star, tail = pattern.lower().partition("*")
            value = value.lower()
            if not star:
                return value == head
            return len(value) >= len(head) + len(tail) and value.startswith(head) and value.endswith(tail)

        for rule in rules:
            if (method in rule["methods"] and any(matches(o, origin) for o in rule["origins"])
                    and all(any(matches(p, h) for p in rule["headers"]) for h in request_headers)):
                return rule
        return None

    def _cors_response(self, rule):
        headers = {"Vary": "Origin, Access-Control-Request-Headers, Access-Control-Request-Method",
                   "Access-Control-Allow-Methods": ", ".join(rule["methods"])}
        if "*" in rule["origins"]:
            headers["Access-Control-Allow-Origin"] = "*"
        else:
            headers["Access-Control-Allow-Origin"] = self.headers["Origin"]
            headers["Access-Control-Allow-Credentials"] = "true"
        if rule["expose"]:
            headers["Access-Control-Expose-Headers"] = ", ".join(rule["expose"])
        if rule["max_age"]:
            headers["Access-Control-Max-Age"] = rule["max_age"]
        return headers

    def _cors_headers(self):
        if self.command == "OPTIONS":
            return {}
        rule = self._cors_rule(self.command)
        return self._cors_response(rule) if rule else {}

    def preflight(self):
        method = self.headers.get("Access-Control-Request-Method", "")
        names = [h.strip() for h in self.headers.get("Access-Control-Request-Headers", "").split(",") if h.strip()]
        rule = self._cors_rule(method, names)
        if not rule:
            raise S3Error("AccessDenied", "CORSResponse: This CORS request is not allowed.")
        headers = self._cors_response(rule)
        if names:
            headers["Access-Control-Allow-Headers"] = ", ".join(names)
        self.respond(200, headers)

    def get_cors(self):
        cors = self.store.bucket(self.bucket)["cors"]
        if not cors:
            raise S3Error("NoSuchCORSConfiguration")
        rules = [x("CORSRule", opt("ID", r["id"]),
                   *(x("AllowedOrigin", v) for v in r["origins"]), *(x("AllowedMethod", v) for v in r["methods"]),
                   *(x("AllowedHeader", v) for v in r["headers"]), *(x("ExposeHeader", v) for v in r["expose"]),
                   opt("MaxAgeSeconds", r["max_age"])) for r in json.loads(cors)["rules"]]
        self.xml(x("CORSConfiguration", *rules, xmlns=NS))

    def put_cors(self):
        root, _ = self.receive_xml("CORSConfiguration")
        rules = []
        for rule in root.findall("CORSRule"):
            def values(tag):
                return [(e.text or "").strip() for e in rule.findall(tag)]
            parsed = {"id": rule.findtext("ID"), "origins": values("AllowedOrigin"), "methods": values("AllowedMethod"),
                      "headers": values("AllowedHeader"), "expose": values("ExposeHeader"),
                      "max_age": rule.findtext("MaxAgeSeconds")}
            if (not parsed["origins"] or not parsed["methods"]
                    or not set(parsed["methods"]) <= {"GET", "PUT", "POST", "DELETE", "HEAD"}):
                raise S3Error("MalformedXML")
            rules.append(parsed)
        if not 1 <= len(rules) <= 100:
            raise S3Error("MalformedXML")
        self.store.configure_bucket(self.bucket, "cors", json.dumps({"rules": rules}))
        self.respond()

    def delete_cors(self):
        self.store.configure_bucket(self.bucket, "cors", None)
        self.respond(204)

    # -------------------------------------------------------------- buckets

    def list_buckets(self):
        prefix, after = self.query.get("prefix", ""), self.query.get("continuation-token", "")
        limit = self.int_param("max-buckets", 10000, 10000, 1)
        found = [b for b in self.store.list_buckets() if b["name"].startswith(prefix) and b["name"] > after]
        page = found[:limit]
        self.xml(x("ListAllMyBucketsResult", owner(), x("Buckets", *(
            x("Bucket", x("Name", b["name"]), x("CreationDate", iso(b["created"]))) for b in page)),
            opt("Prefix", prefix),
            x("ContinuationToken", page[-1]["name"]) if len(found) > limit else None, xmlns=NS))

    def create_bucket(self):
        self.receive(lambda data: None, limit=MAX_XML)  # LocationConstraint is irrelevant here
        self.store.create_bucket(self.bucket)
        self.respond(200, {"Location": f"/{self.bucket}"})

    def head_bucket(self):
        self.respond(200, {"x-amz-bucket-region": self.config.region})

    def delete_bucket(self):
        self.store.delete_bucket(self.bucket)
        self.respond(204)

    def get_location(self):
        region = self.config.region
        self.xml(x("LocationConstraint", None if region == "us-east-1" else region, xmlns=NS))

    def get_versioning(self):
        self.xml(x("VersioningConfiguration", opt("Status", self.store.bucket(self.bucket)["versioning"]), xmlns=NS))

    def put_versioning(self):
        root, _ = self.receive_xml("VersioningConfiguration")
        status = root.findtext("Status")
        if status not in ("Enabled", "Suspended"):
            raise S3Error("MalformedXML")
        if root.findtext("MfaDelete") == "Enabled":
            raise S3Error("NotImplemented", "MFA delete is not supported by this server")
        self.store.configure_bucket(self.bucket, "versioning", status)
        self.respond()

    def get_acl(self):
        if self.key:
            self.store.get(self.bucket, self.key, self.query.get("versionId"))
        grantee = Raw(f'<Grantee xmlns:xsi="{XSI}" xsi:type="CanonicalUser">'
                      f"<ID>{OWNER_ID}</ID><DisplayName>s3server</DisplayName></Grantee>")
        self.xml(x("AccessControlPolicy", owner(),
                   x("AccessControlList", x("Grant", grantee, x("Permission", "FULL_CONTROL"))), xmlns=NS))

    def put_acl(self):
        # Same behaviour as AWS buckets with ACLs disabled (the default since 2023).
        self.receive(lambda data: None, limit=MAX_XML)
        if self.headers.get("x-amz-acl") not in ("private", "bucket-owner-full-control"):
            raise S3Error("AccessControlListNotSupported")
        self.respond()

    # -------------------------------------------------------------- tagging

    def _receive_tags(self, limit):
        root, _ = self.receive_xml("Tagging")
        return check_tags([(t.findtext("Key") or "", t.findtext("Value") or "") for t in root.iter("Tag")], limit)

    def _tags_xml(self, tags):
        return x("Tagging", x("TagSet", *(x("Tag", x("Key", k), x("Value", v)) for k, v in tags.items())), xmlns=NS)

    def get_bucket_tags(self):
        tags = self.store.bucket(self.bucket)["tags"]
        if not tags:
            raise S3Error("NoSuchTagSet")
        self.xml(self._tags_xml(json.loads(tags)))

    def put_bucket_tags(self):
        self.store.configure_bucket(self.bucket, "tags", json.dumps(self._receive_tags(50)))
        self.respond(204)

    def delete_bucket_tags(self):
        self.store.configure_bucket(self.bucket, "tags", None)
        self.respond(204)

    def _version_header(self, obj):
        versioned = self.store.bucket(obj.bucket)["versioning"]
        return {"x-amz-version-id": obj.version_id} if versioned else {}

    def get_tags(self):
        obj = self.store.get(self.bucket, self.key, self.query.get("versionId"))
        self.xml(self._tags_xml(obj.meta.get("tags", {})), self._version_header(obj))

    def put_tags(self):
        tags = self._receive_tags(10)
        obj = self.store.update_tags(self.bucket, self.key, self.query.get("versionId"), tags)
        self.respond(200, self._version_header(obj))

    def delete_tags(self):
        obj = self.store.update_tags(self.bucket, self.key, self.query.get("versionId"), {})
        self.respond(204, self._version_header(obj))

    # -------------------------------------------------------------- listing

    def _encoder(self):
        encoding = self.query.get("encoding-type")
        if encoding not in (None, "", "url"):
            raise S3Error("InvalidArgument", "Invalid Encoding Method specified in Request")
        return (lambda text: quote(text, safe="/")) if encoding else (lambda text: text)

    def list_objects(self):
        q, enc = self.query, self._encoder()
        v2 = q.get("list-type") == "2"
        prefix, delimiter = q.get("prefix", ""), q.get("delimiter", "")
        limit = self.int_param("max-keys", 1000, 1000)
        skip_group = None
        if v2:
            after, token = q.get("start-after", ""), q.get("continuation-token")
            if token is not None:
                try:
                    after, skip_group = json.loads(base64.urlsafe_b64decode(token))
                    assert isinstance(after, str) and isinstance(skip_group, (str, type(None)))
                except (ValueError, TypeError, AssertionError):
                    raise S3Error("InvalidArgument", "The continuation token provided is incorrect") from None
        else:
            after = q.get("marker", "")
            skip_group = after if delimiter and after.endswith(delimiter) else None
        objects, prefixes, last = self.store.list_objects(self.bucket, prefix, delimiter, after, skip_group, limit)

        def contents(o):
            checksum = o.meta.get("checksum")
            return x("Contents", x("Key", enc(o.key)), x("LastModified", iso(o.modified)), x("ETag", quoted(o.etag)),
                     x("ChecksumAlgorithm", checksum["algorithm"]) if checksum else None,
                     x("ChecksumType", checksum["type"]) if checksum else None,
                     x("Size", o.size), x("StorageClass", o.meta.get("class", "STANDARD")),
                     owner() if not v2 or q.get("fetch-owner") == "true" else None)

        fields = [x("Name", self.bucket), x("Prefix", enc(prefix)), opt("Delimiter", enc(delimiter)),
                  x("MaxKeys", limit), opt("EncodingType", q.get("encoding-type")),
                  x("IsTruncated", "true" if last is not None else "false")]
        if v2:
            fields += [x("KeyCount", len(objects) + len(prefixes)), opt("StartAfter", enc(q.get("start-after", ""))),
                       opt("ContinuationToken", q.get("continuation-token"))]
            if last is not None:
                token = json.dumps([last, prefixes[-1] if prefixes and prefixes[-1] == last else None])
                fields.append(x("NextContinuationToken", base64.urlsafe_b64encode(token.encode()).decode()))
        else:
            fields.append(x("Marker", enc(after)))
            if last is not None:
                fields.append(x("NextMarker", enc(last)))
        self.xml(x("ListBucketResult", *fields, *map(contents, objects),
                   *(x("CommonPrefixes", x("Prefix", enc(p))) for p in prefixes), xmlns=NS))

    def list_versions(self):
        q, enc = self.query, self._encoder()
        prefix, delimiter = q.get("prefix", ""), q.get("delimiter", "")
        key_marker, id_marker = q.get("key-marker", ""), q.get("version-id-marker", "")
        limit = self.int_param("max-keys", 1000, 1000)
        versions, prefixes, next_key, next_id = self.store.list_versions(
            self.bucket, prefix, delimiter, key_marker, id_marker, limit)

        def entry(v):
            common = (x("Key", enc(v.key)), x("VersionId", v.version_id), x("IsLatest", str(v.latest).lower()),
                      x("LastModified", iso(v.modified)))
            if v.delete_marker:
                return x("DeleteMarker", *common, owner())
            return x("Version", *common, x("ETag", quoted(v.etag)), x("Size", v.size),
                     x("StorageClass", v.meta.get("class", "STANDARD")), owner())

        self.xml(x("ListVersionsResult", x("Name", self.bucket), x("Prefix", enc(prefix)),
                   x("KeyMarker", enc(key_marker)), x("VersionIdMarker", id_marker), opt("Delimiter", enc(delimiter)),
                   x("MaxKeys", limit), opt("EncodingType", q.get("encoding-type")),
                   x("IsTruncated", "true" if next_key is not None else "false"),
                   opt("NextKeyMarker", enc(next_key or "")), opt("NextVersionIdMarker", next_id),
                   *map(entry, versions), *(x("CommonPrefixes", x("Prefix", enc(p))) for p in prefixes), xmlns=NS))

    # ---------------------------------------------------------- object read

    def _object_headers(self, obj):
        meta = obj.meta
        headers = {"Content-Type": "binary/octet-stream", **meta.get("headers", {})}
        headers.update({"ETag": quoted(obj.etag), "Last-Modified": formatdate(int(obj.modified), usegmt=True),
                        "Accept-Ranges": "bytes", **self._version_header(obj)})
        headers.update({f"x-amz-meta-{k}": v for k, v in meta.get("user", {}).items()})
        if meta.get("tags"):
            headers["x-amz-tagging-count"] = len(meta["tags"])
        if meta.get("class", "STANDARD") != "STANDARD":
            headers["x-amz-storage-class"] = meta["class"]
        return headers

    def _check_conditions(self, obj, prefix="", headers=None, not_modified=True):
        get = self.headers.get
        match, none_match = get(prefix + "If-Match"), get(prefix + "If-None-Match")
        since = http_date(get(prefix + "If-Modified-Since"))
        unmodified_since = http_date(get(prefix + "If-Unmodified-Since"))
        modified = int(obj.modified)
        if match is not None:
            if not etag_matches(match, obj.etag):
                raise S3Error("PreconditionFailed")
        elif unmodified_since is not None and modified > unmodified_since:
            raise S3Error("PreconditionFailed")
        if (etag_matches(none_match, obj.etag) if none_match is not None
                else since is not None and modified <= since):
            if not_modified:
                raise NotModified(headers)
            raise S3Error("PreconditionFailed")

    def get_object(self):
        q = self.query
        obj, source = self.store.open(self.bucket, self.key, q.get("versionId"))
        with source:
            headers = self._object_headers(obj)
            unmodified = {k: v for k, v in headers.items()
                          if k in ("ETag", "Last-Modified", "Cache-Control", "Expires", "x-amz-version-id")}
            self._check_conditions(obj, headers=unmodified)
            for name in STORED_HEADERS:
                if (value := q.get(f"response-{name.lower()}")) is not None:
                    headers[name] = value

            start, end, status = 0, obj.size - 1, 200
            parts = obj.meta.get("parts")
            if "partNumber" in q:
                if "Range" in self.headers:
                    raise S3Error("InvalidRequest", "Cannot specify both Range header and partNumber query parameter")
                number, sizes = self.int_param("partNumber", 1, None, 1), parts or [obj.size]
                if number > len(sizes):
                    raise S3Error("InvalidPartNumber")
                start = sum(sizes[:number - 1])
                end, status = start + sizes[number - 1] - 1, 206 if obj.size else 200
                if parts:
                    headers["x-amz-mp-parts-count"] = len(parts)
            elif "Range" in self.headers:
                condition = self.headers.get("If-Range")
                applies = (condition is None or condition.strip('" ') == obj.etag
                           or http_date(condition) == int(obj.modified))
                if applies and (found := parse_range(self.headers["Range"], obj.size)):
                    (start, end), status = found, 206
            checksum = obj.meta.get("checksum")
            if checksum and status == 200 and self.headers.get("x-amz-checksum-mode", "").upper() == "ENABLED":
                headers[f"x-amz-checksum-{checksum['algorithm'].lower()}"] = checksum["value"]
                headers["x-amz-checksum-type"] = checksum["type"]
            if status == 206:
                headers["Content-Range"] = f"bytes {start}-{end}/{obj.size}"
            remaining = headers["Content-Length"] = end - start + 1
            self.start(status, headers)
            if self.command == "HEAD":
                return
            source.seek(start)
            buffer = memoryview(bytearray(min(CHUNK, max(remaining, 1))))
            while remaining:
                count = source.readinto(buffer[:min(len(buffer), remaining)])
                if not count:       # truncated by another program
                    log.error("%s/%s ended early", self.bucket, self.key)
                    self.close_connection = True
                    return
                self.connection.sendall(buffer[:count])
                remaining -= count

    def get_attributes(self):
        obj = self.store.get(self.bucket, self.key, self.query.get("versionId"))
        wanted = {a.strip() for v in self.headers.get_all("x-amz-object-attributes") or [] for a in v.split(",")}
        if not wanted - {""}:
            raise S3Error("InvalidArgument", "x-amz-object-attributes is required")
        checksum, parts = obj.meta.get("checksum"), obj.meta.get("parts")
        fields = []
        if "ETag" in wanted:
            fields.append(x("ETag", obj.etag))
        if "Checksum" in wanted and checksum:
            fields.append(x("Checksum", x(f"Checksum{checksum['algorithm']}", checksum["value"]),
                            x("ChecksumType", checksum["type"])))
        if "ObjectParts" in wanted and parts:
            limit = int(self.headers.get("x-amz-max-parts") or 1000)
            after = int(self.headers.get("x-amz-part-number-marker") or 0)
            page = list(enumerate(parts, 1))[after:after + limit]
            fields.append(x("ObjectParts", x("PartsCount", len(parts)), x("PartNumberMarker", after),
                            x("NextPartNumberMarker", page[-1][0] if page else after), x("MaxParts", limit),
                            x("IsTruncated", str(after + limit < len(parts)).lower()),
                            *(x("Part", x("PartNumber", n), x("Size", s)) for n, s in page)))
        if "StorageClass" in wanted:
            fields.append(x("StorageClass", obj.meta.get("class", "STANDARD")))
        if "ObjectSize" in wanted:
            fields.append(x("ObjectSize", obj.size))
        self.xml(x("GetObjectAttributesResponse", *fields, xmlns=NS),
                 {"Last-Modified": formatdate(int(obj.modified), usegmt=True), **self._version_header(obj)})

    # --------------------------------------------------------- object write

    def _metadata(self, source=None):
        """Metadata to store, from the given headers (default: the request's)."""
        source = source or self.headers
        headers = {n: source[n] for n in STORED_HEADERS if source.get(n)}
        if "Content-Encoding" in headers:   # transport detail, not a property of the object
            codings = [c.strip() for c in headers.pop("Content-Encoding").split(",")]
            if kept := ", ".join(c for c in codings if c and c.lower() != "aws-chunked"):
                headers["Content-Encoding"] = kept
        user = {}
        for name in dict.fromkeys(map(str.lower, source.keys())):
            if name.startswith("x-amz-meta-"):
                user[name[len("x-amz-meta-"):]] = ",".join(source.get_all(name))
        if sum(len(k) + len(v) for k, v in user.items()) > 2048:
            raise S3Error("MetadataTooLarge")
        meta = {"headers": headers, "user": user}
        if source.get("x-amz-tagging"):
            meta["tags"] = check_tags(parse_qsl(source["x-amz-tagging"], keep_blank_values=True))
        if source.get("x-amz-storage-class", "STANDARD") != "STANDARD":
            meta["class"] = source["x-amz-storage-class"]
        return meta

    @staticmethod
    def _full_checksum(checksums):
        for algorithm, value in checksums.items():
            return {"algorithm": algorithm, "value": value, "type": "FULL_OBJECT"}
        return None

    @staticmethod
    def _checksum_headers(meta):
        checksum = meta.get("checksum")
        return {f"x-amz-checksum-{checksum['algorithm'].lower()}": checksum["value"],
                "x-amz-checksum-type": checksum["type"]} if checksum else {}

    def put_object(self):
        meta, condition = self._metadata(), write_condition(self.headers)
        if "If-Match" in self.headers or "If-None-Match" in self.headers:
            try:    # cheap early answer; repeated atomically in put()
                condition(self.store.get(self.bucket, self.key))
            except S3Error as e:
                if e.code != "NoSuchKey" or "If-Match" in self.headers:
                    raise
        with self.store.temp_file() as (f, path):
            upload = self.receive_file(f)
            if checksum := self._full_checksum(upload.checksums):
                meta["checksum"] = checksum
            obj = self.store.put(self.bucket, self.key, path, upload.md5, meta, condition)
        self.respond(200, {"ETag": quoted(obj.etag), **self._checksum_headers(meta), **self._version_header(obj)})

    def _open_copy_source(self):
        path, _, query = self.headers["x-amz-copy-source"].partition("?")
        bucket, _, key = decode(path).removeprefix("/").partition("/")
        if not bucket or not key:
            raise S3Error("InvalidArgument", "Copy Source must mention the source bucket and key: sourcebucket/sourcekey")
        version = dict(parse_qsl(query)).get("versionId")
        obj, source = self.store.open(bucket, key, version)
        try:
            self._check_conditions(obj, "x-amz-copy-source-", not_modified=False)
        except S3Error:
            source.close()
            raise
        return obj, source, version

    def _copy_data(self, source, f, size, algorithms):
        md5 = hashlib.md5(usedforsecurity=False)
        hashers = {name: ALGORITHMS[name]() for name in algorithms}
        remaining = size
        while remaining:
            data = source.read(min(CHUNK, remaining))
            if not data:
                raise OSError("Copy source ended early")
            for sink in (md5, *hashers.values()):
                sink.update(data)
            f.write(data)
            remaining -= len(data)
        if f.tell() != size:
            raise OSError("Short write, is the disk full?")
        self.store.seal(f)
        return Upload(size, md5.hexdigest(), {name: b64(h.digest()) for name, h in hashers.items()})

    def _copy_headers(self, original):
        version = self._version_header(original).get("x-amz-version-id")
        return {"x-amz-copy-source-version-id": version}

    def copy_object(self):
        self.receive(lambda data: None, limit=0)
        directives = [self.headers.get(f"x-amz-{n}-directive", "COPY").upper() for n in ("metadata", "tagging")]
        if not set(directives) <= {"COPY", "REPLACE"}:
            raise S3Error("InvalidArgument", "Unknown metadata or tagging directive")
        requested, condition = self._metadata(), write_condition(self.headers)
        algorithm = self.headers.get("x-amz-checksum-algorithm", "").upper()
        if algorithm and algorithm not in ALGORITHMS:
            raise S3Error("InvalidRequest", "Checksum algorithm provided is unsupported")
        original, source, version = self._open_copy_source()
        if ((original.bucket, original.key) == (self.bucket, self.key) and version is None
                and "REPLACE" not in directives and "class" not in requested and not algorithm):
            source.close()
            raise S3Error("InvalidRequest", "This copy request is illegal because it is trying to copy an object to "
                          "itself without changing the object's metadata, storage class or encryption attributes.")
        chosen = requested if directives[0] == "REPLACE" else original.meta
        meta = {"headers": chosen.get("headers", {}), "user": chosen.get("user", {})}
        if tags := (requested if directives[1] == "REPLACE" else original.meta).get("tags"):
            meta["tags"] = tags
        if "class" in requested:
            meta["class"] = requested["class"]
        algorithm = algorithm or (original.meta.get("checksum") or {}).get("algorithm")

        def operation():
            with source, self.store.temp_file() as (f, path):
                upload = self._copy_data(source, f, original.size, [algorithm] if algorithm else [])
                if checksum := self._full_checksum(upload.checksums):
                    meta["checksum"] = checksum
                obj = self.store.put(self.bucket, self.key, path, upload.md5, meta, condition)
            return (x("CopyObjectResult", x("LastModified", iso(obj.modified)), x("ETag", quoted(obj.etag)),
                      *(x(f"Checksum{k}", v) for k, v in upload.checksums.items()), xmlns=NS),
                    {**self._version_header(obj), **self._copy_headers(original)})
        self.xml_slow(operation)

    def delete_object(self):
        version, marker = self.store.delete(self.bucket, self.key, self.query.get("versionId"),
                                            write_condition(self.headers))
        self.respond(204, {"x-amz-version-id": version, "x-amz-delete-marker": "true" if marker else None})

    def delete_objects(self):
        root, _ = self.receive_xml("Delete")
        objects = root.findall("Object")
        if not 1 <= len(objects) <= 1000:
            raise S3Error("MalformedXML")
        quiet = (root.findtext("Quiet") or "").strip().lower() == "true"
        results = []
        for item in objects:
            key, wanted, etag = item.findtext("Key") or "", item.findtext("VersionId") or None, item.findtext("ETag")
            condition = Message()
            if etag:
                condition["If-Match"] = etag
            try:
                if not key:
                    raise S3Error("InvalidArgument", "Key must not be empty")
                version, marker = self.store.delete(self.bucket, check_key(key), wanted, write_condition(condition))
            except S3Error as e:
                results.append(x("Error", x("Key", key), opt("VersionId", wanted), x("Code", e.code),
                                 x("Message", e.message)))
                continue
            except OSError:
                log.exception("Could not delete %s/%s", self.bucket, key)
                results.append(x("Error", x("Key", key), x("Code", "InternalError"), x("Message", "Internal error")))
                continue
            if not quiet:
                results.append(x("Deleted", x("Key", key), opt("VersionId", wanted),
                                 x("DeleteMarker", "true") if marker else None,
                                 x("DeleteMarkerVersionId", version) if marker else None))
        self.xml(x("DeleteResult", *results, xmlns=NS))

    # ------------------------------------------------------------ multipart

    def create_upload(self):
        self.receive(lambda data: None, limit=0)
        meta = self._metadata()
        algorithm = self.headers.get("x-amz-checksum-algorithm", "").upper()
        if algorithm:
            if algorithm not in ALGORITHMS:
                raise S3Error("InvalidRequest", "Checksum algorithm provided is unsupported")
            kind = self.headers.get("x-amz-checksum-type", "").upper()
            kind = kind or ("FULL_OBJECT" if algorithm == "CRC64NVME" else "COMPOSITE")
            allowed = {"CRC64NVME": ["FULL_OBJECT"], "SHA1": ["COMPOSITE"], "SHA256": ["COMPOSITE"]}
            if kind not in allowed.get(algorithm, ["FULL_OBJECT", "COMPOSITE"]):
                raise S3Error("InvalidRequest", f"The {kind} checksum type cannot be used with {algorithm}")
            meta["checksum"] = {"algorithm": algorithm, "type": kind}
        upload_id = self.store.create_upload(self.bucket, self.key, meta)
        headers = {"x-amz-checksum-algorithm": algorithm, "x-amz-checksum-type": kind} if algorithm else {}
        self.xml(x("InitiateMultipartUploadResult", x("Bucket", self.bucket), x("Key", self.key),
                   x("UploadId", upload_id), xmlns=NS), headers)

    def _part_target(self):
        upload = self.store.upload(self.bucket, self.key, self.query["uploadId"])
        number = self.int_param("partNumber", 0, None, 1)
        if not 1 <= number <= 10000:
            raise S3Error("InvalidArgument", "Part number must be an integer between 1 and 10000, inclusive")
        return upload["id"], number, (upload["meta"].get("checksum") or {}).get("algorithm")

    def upload_part(self):
        upload_id, number, algorithm = self._part_target()
        with self.store.temp_file() as (f, path):
            upload = self.receive_file(f, [algorithm] if algorithm else [])
            self.store.put_part(self.bucket, self.key, upload_id, number, path, upload.md5,
                                upload.checksums.get(algorithm))
        self.respond(200, {"ETag": quoted(upload.md5),
                           **{f"x-amz-checksum-{k.lower()}": v for k, v in upload.checksums.items()}})

    def upload_part_copy(self):
        self.receive(lambda data: None, limit=0)
        upload_id, number, algorithm = self._part_target()
        original, source, _ = self._open_copy_source()
        start, size = 0, original.size
        if header := self.headers.get("x-amz-copy-source-range"):
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", header.strip(), re.ASCII)
            if not match or not int(match[1]) <= int(match[2]) < original.size:
                source.close()
                raise S3Error("InvalidArgument", "The x-amz-copy-source-range value must be of the form "
                              "bytes=first-last and lie within the source object")
            start, size = int(match[1]), int(match[2]) - int(match[1]) + 1

        def operation():
            with source, self.store.temp_file() as (f, path):
                source.seek(start)
                upload = self._copy_data(source, f, size, [algorithm] if algorithm else [])
                modified = self.store.put_part(self.bucket, self.key, upload_id, number, path, upload.md5,
                                               upload.checksums.get(algorithm))
            return (x("CopyPartResult", x("LastModified", iso(modified)), x("ETag", quoted(upload.md5)),
                      *(x(f"Checksum{k}", v) for k, v in upload.checksums.items()), xmlns=NS),
                    self._copy_headers(original))
        self.xml_slow(operation)

    def complete_upload(self):
        root, _ = self.receive_xml("CompleteMultipartUpload")
        upload = self.store.upload(self.bucket, self.key, self.query["uploadId"])
        condition = write_condition(self.headers)
        meta = upload["meta"]
        checksum = meta.get("checksum")
        stored = {p["number"]: p for p in self.store.list_parts(upload["id"])}
        parts, previous = [], 0
        for item in root.findall("Part"):
            try:
                number = int(item.findtext("PartNumber"))
            except (TypeError, ValueError):
                raise S3Error("MalformedXML") from None
            if number <= previous:
                raise S3Error("InvalidPartOrder")
            previous, part = number, stored.get(number)
            if not part or (item.findtext("ETag") or "").strip().strip('"') != part["etag"]:
                raise S3Error("InvalidPart")
            if checksum:
                claimed = item.findtext(f"Checksum{checksum['algorithm']}")
                if claimed is not None and claimed.strip() != part["checksum"]:
                    raise S3Error("InvalidPart")
            parts.append(part)
        if not parts:
            raise S3Error("MalformedXML")
        if any(p["size"] < MIN_PART for p in parts[:-1]):
            raise S3Error("EntityTooSmall")
        size = sum(p["size"] for p in parts)
        if self.headers.get("x-amz-mp-object-size", str(size)).strip() != str(size):
            raise S3Error("InvalidRequest", "The provided 'x-amz-mp-object-size' header value does not match the object")
        digest = hashlib.md5(b"".join(bytes.fromhex(p["etag"]) for p in parts), usedforsecurity=False).hexdigest()
        etag = f"{digest}-{len(parts)}"
        meta["parts"] = [p["size"] for p in parts]

        hasher = None

        def set_checksum(value):
            claimed = self.headers.get(f"x-amz-checksum-{checksum['algorithm'].lower()}")
            if claimed is not None and claimed.strip().split("-")[0] != value.split("-")[0]:
                raise S3Error("BadDigest")
            checksum["value"] = value

        if checksum and checksum["type"] == "COMPOSITE":
            set_checksum(composite(checksum["algorithm"], [p["checksum"] for p in parts]))
        elif checksum:
            hasher = ALGORITHMS[checksum["algorithm"]]()

        def operation():
            obj = self.store.complete_upload(
                self.bucket, self.key, upload["id"], parts, etag, meta, condition,
                (hasher, lambda h: set_checksum(b64(h.digest()))))
            location = f"http://{self.headers.get('Host', '')}{self.raw_path}"
            return (x("CompleteMultipartUploadResult", x("Location", location), x("Bucket", self.bucket),
                      x("Key", self.key), x("ETag", quoted(obj.etag)),
                      *((x(f"Checksum{checksum['algorithm']}", checksum["value"]),
                         x("ChecksumType", checksum["type"])) if checksum else ()), xmlns=NS),
                    self._version_header(obj))
        self.xml_slow(operation)

    def abort_upload(self):
        self.store.abort_upload(self.bucket, self.key, self.query["uploadId"])
        self.respond(204)

    def list_parts(self):
        upload = self.store.upload(self.bucket, self.key, self.query["uploadId"])
        marker = self.int_param("part-number-marker", 0)
        limit = self.int_param("max-parts", 1000, 1000)
        parts = self.store.list_parts(upload["id"], marker, limit + 1)
        truncated, parts = len(parts) > limit > 0, parts[:limit]
        checksum = upload["meta"].get("checksum")
        self.xml(x("ListPartsResult", x("Bucket", self.bucket), x("Key", self.key), x("UploadId", upload["id"]),
                   owner("Initiator"), owner(), x("StorageClass", upload["meta"].get("class", "STANDARD")),
                   x("PartNumberMarker", marker), x("NextPartNumberMarker", parts[-1]["number"] if parts else 0),
                   x("MaxParts", limit), x("IsTruncated", str(truncated).lower()),
                   *((x("ChecksumAlgorithm", checksum["algorithm"]), x("ChecksumType", checksum["type"]))
                     if checksum else ()),
                   *(x("Part", x("PartNumber", p["number"]), x("LastModified", iso(p["modified"])),
                       x("ETag", quoted(p["etag"])), x("Size", p["size"]),
                       x(f"Checksum{checksum['algorithm']}", p["checksum"]) if checksum else None)
                     for p in parts), xmlns=NS))

    def list_uploads(self):
        q, enc = self.query, self._encoder()
        prefix, delimiter = q.get("prefix", ""), q.get("delimiter", "")
        key_marker, id_marker = q.get("key-marker", ""), q.get("upload-id-marker", "")
        limit = self.int_param("max-uploads", 1000, 1000)
        uploads, prefixes, next_key, next_id = self.store.list_uploads(
            self.bucket, prefix, delimiter, key_marker, id_marker, limit)
        self.xml(x("ListMultipartUploadsResult", x("Bucket", self.bucket), x("KeyMarker", enc(key_marker)),
                   x("UploadIdMarker", id_marker), opt("NextKeyMarker", enc(next_key or "")),
                   opt("NextUploadIdMarker", next_id), x("Prefix", enc(prefix)), opt("Delimiter", enc(delimiter)),
                   x("MaxUploads", limit), opt("EncodingType", q.get("encoding-type")),
                   x("IsTruncated", "true" if next_key is not None else "false"),
                   *(x("Upload", x("Key", enc(u["key"])), x("UploadId", u["id"]), owner("Initiator"), owner(),
                       x("StorageClass", u["meta"].get("class", "STANDARD")), x("Initiated", iso(u["created"])))
                     for u in uploads),
                   *(x("CommonPrefixes", x("Prefix", enc(p))) for p in prefixes), xmlns=NS))

    # ------------------------------------------------- browser form uploads

    def _read_form(self, boundary):
        """Form fields up to the file; returns (fields, file name, file reader)."""
        if self.body.readline().rstrip() != b"--" + boundary:
            raise S3Error("MalformedPOSTRequest")
        fields, total = Message(), 0
        while True:
            part = Message()
            while line := self.body.readline().rstrip(b"\r\n"):
                name, _, value = line.decode("utf-8", "replace").partition(":")
                part[name.strip()] = value.strip()
            name = part.get_param("name", header="content-disposition")
            if not isinstance(name, str):
                raise S3Error("MalformedPOSTRequest")
            reader = FormFile(self.body, boundary)
            if name.lower() == "file":
                filename = part.get_param("filename", "", header="content-disposition")
                return fields, re.split(r"[/\\]", str(filename))[-1], reader
            value = b""
            while True:
                line = self.body.readline()
                total += len(line)
                if not line or total > 1024 * 1024:
                    raise S3Error("MalformedPOSTRequest")
                if line.startswith(b"--" + boundary) and (value.endswith(b"\r\n") or not value):
                    break
                value += line
            if line.rstrip() == b"--" + boundary + b"--":
                raise S3Error("InvalidArgument", "POST requires exactly one file upload per request.")
            fields[name] = value.removesuffix(b"\r\n").decode("utf-8", "replace")

    def _check_policy(self, fields, key):
        """Validate signature and policy; returns the allowed (min, max) size."""
        policy = fields.get("policy")
        if not policy or fields.get("x-amz-algorithm") != auth.ALGORITHM:
            raise S3Error("AccessDenied")
        credential = auth.Credential.parse(fields.get("x-amz-credential", ""), self.config, "InvalidArgument")
        context = auth.SigningContext(auth.signing_key(self.config.secret_key, credential.date, credential.region),
                                      "", "", "", "")
        try:
            expected = context.sign(policy)
            if not auth.signatures_equal(expected, fields.get("x-amz-signature", "")):
                raise S3Error("SignatureDoesNotMatch")
            document = json.loads(base64.b64decode(policy))
            expires = datetime.fromisoformat(document["expiration"].replace("Z", "+00:00"))
            if expires.tzinfo is None:
                expires = expires.replace(tzinfo=timezone.utc)
            expired = expires.timestamp() < time.time()
            conditions = document["conditions"]
            size_range, covered = (0, None), set()
            values = {k.lower(): v for k, v in fields.items()}
            values.update(key=key, bucket=self.bucket)
            failed = None
            for condition in conditions:
                if isinstance(condition, dict):
                    condition = next(["eq", "$" + k, v] for k, v in condition.items())
                operator, name, expected = condition
                if operator.lower() == "content-length-range":
                    size_range = int(name), int(expected)
                    continue
                name = name.removeprefix("$").lower()
                covered.add(name)
                actual = values.get(name, "")
                passed = {"eq": actual == str(expected), "starts-with": actual.startswith(str(expected))}
                if not passed[operator.lower()]:
                    failed = condition
        except (ValueError, KeyError, TypeError, AttributeError, StopIteration, UnicodeError):
            raise S3Error("InvalidArgument", "Invalid Policy document") from None
        if expired:
            raise S3Error("AccessDenied", "Invalid according to Policy: Policy expired.")
        if failed:
            raise S3Error("AccessDenied", f"Invalid according to Policy: Policy Condition failed: {json.dumps(failed)}")
        extra = {n for n in values if n not in ("policy", "x-amz-signature", "bucket")
                 and not n.startswith("x-ignore-")} - covered
        if extra:
            raise S3Error("AccessDenied", f"Invalid according to Policy: Extra input fields: {', '.join(sorted(extra))}")
        return size_range

    def post_object(self):
        boundary = self.headers.get_boundary()
        if not boundary:
            raise S3Error("MalformedPOSTRequest")
        fields, filename, reader = self._read_form(boundary.encode("latin-1"))
        self.key = check_key(fields.get("key", "").replace("${filename}", filename))
        minimum, maximum = self._check_policy(fields, self.key)
        if not self.key:
            raise S3Error("InvalidArgument", "Bucket POST must contain a field named 'key'.")
        self.store.bucket(self.bucket)
        for name in fields.keys():
            if name.lower().startswith(("x-amz-server-side-encryption", "x-amz-object-lock-")):
                raise S3Error("NotImplemented", f"{name} is not supported by this server")
        meta = self._metadata(fields)
        hashers = {a: ALGORITHMS[a]() for a in ALGORITHMS if f"x-amz-checksum-{a.lower()}" in fields}
        md5, size = hashlib.md5(usedforsecurity=False), 0
        with self.store.temp_file() as (f, path):
            while not reader.done:
                data = reader.read(CHUNK)
                size += len(data)
                if maximum is not None and size > maximum:
                    raise S3Error("EntityTooLarge")
                for sink in (md5, *hashers.values()):
                    sink.update(data)
                f.write(data)
            if size < minimum:
                raise S3Error("EntityTooSmall")
            if f.tell() != size:
                raise OSError("Short write, is the disk full?")
            self.store.seal(f)
            checksums = {a: b64(h.digest()) for a, h in hashers.items()}
            if any(fields[f"x-amz-checksum-{a.lower()}"].strip() != v for a, v in checksums.items()):
                raise S3Error("BadDigest")
            if checksum := self._full_checksum(checksums):
                meta["checksum"] = checksum
            obj = self.store.put(self.bucket, self.key, path, md5.hexdigest(), meta)

        location = f"http://{self.headers.get('Host', '')}{self.raw_path.rstrip('/')}/{quote(self.key)}"
        headers = {"ETag": quoted(obj.etag), "Location": location, **self._version_header(obj)}
        redirect = fields.get("success_action_redirect") or fields.get("redirect")
        if redirect and re.match(r"https?://", redirect):
            query = urlencode({"bucket": self.bucket, "key": self.key, "etag": quoted(obj.etag)})
            headers["Location"] = f"{redirect}{'&' if '?' in redirect else '?'}{query}"
            return self.respond(303, headers)
        status = fields.get("success_action_status")
        if status == "201":
            return self.xml(x("PostResponse", x("Location", location), x("Bucket", self.bucket), x("Key", self.key),
                              x("ETag", quoted(obj.etag))), headers, 201)
        self.respond(200 if status == "200" else 204, headers)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128
    # On Windows this option would let two servers share the port.
    allow_reuse_address = not WINDOWS

    def __init__(self, config, storage):
        self.config, self.storage = config, storage
        self.commands = Commands(config.root)
        if ":" in config.host:
            self.address_family = socket.AF_INET6
        super().__init__((config.host, config.port), Handler)

    def server_bind(self):
        # Skip HTTPServer.server_bind: its reverse DNS lookup can take seconds.
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) if self.allow_reuse_address else None
        self.socket.bind(self.server_address)
        self.server_address = self.socket.getsockname()
        self.server_name, self.server_port = self.server_address[:2]

    def server_close(self):
        super().server_close()
        self.commands.close()

    def handle_error(self, request, client_address):
        log.debug("Connection from %s failed", client_address, exc_info=True)
