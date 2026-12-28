"""AWS Signature Version 4: Authorization header and presigned URLs."""
import hashlib
import hmac
import re
import time
from calendar import timegm
from dataclasses import dataclass
from urllib.parse import quote, unquote_to_bytes

from .errors import S3Error

ALGORITHM = "AWS4-HMAC-SHA256"
MAX_SKEW = 15 * 60
MAX_EXPIRES = 7 * 24 * 3600


def _hmac(key, text):
    return hmac.new(key, text.encode("latin-1"), hashlib.sha256).digest()


def signing_key(secret, date, region):
    key = hmac.new(b"AWS4" + secret.encode(), date.encode(), hashlib.sha256).digest()
    for part in (region, "s3", "aws4_request"):
        key = _hmac(key, part)
    return key


def signatures_equal(a, b):
    return hmac.compare_digest(a.encode("utf-8", "replace"), b.encode("utf-8", "replace"))


def parse_date(text):
    try:
        return timegm(time.strptime(text, "%Y%m%dT%H%M%SZ"))
    except (ValueError, TypeError):
        raise S3Error("AccessDenied", "AWS authentication requires a valid Date or x-amz-date header") from None


@dataclass
class Credential:
    date: str
    region: str

    @classmethod
    def parse(cls, text, config, error_code):
        # The access key may itself contain slashes.
        parts = text.rsplit("/", 4)
        if len(parts) != 5 or parts[3] != "s3" or parts[4] != "aws4_request":
            raise S3Error(error_code, "Credential must be <access key>/<date>/<region>/s3/aws4_request")
        if not signatures_equal(parts[0], config.access_key):
            raise S3Error("InvalidAccessKeyId")
        return cls(parts[1], parts[2])

    @property
    def scope(self):
        return f"{self.date}/{self.region}/s3/aws4_request"


@dataclass
class SigningContext:
    """What is needed to verify the chunks of a streaming upload."""
    key: bytes
    amz_date: str
    scope: str
    signature: str
    payload_hash: str

    def sign(self, *lines):
        return hmac.new(self.key, "\n".join(lines).encode("latin-1"), hashlib.sha256).hexdigest()


def _canonical_headers(names, headers):
    lines = []
    for name in names:
        values = headers.get_all(name)
        if values is None:
            # Some proxies/HTTP stacks strip Expect; everything else must be present.
            if name != "expect":
                raise S3Error("SignatureDoesNotMatch", f"Signed header '{name}' is missing")
            values = ["100-continue"]
        lines.append(f"{name}:{','.join(' '.join(v.split()) for v in values)}\n")
    return "".join(lines)


def authenticate(config, method, raw_path, params, headers):
    query = dict(params)
    authorization = headers.get("Authorization", "")
    presigned = "X-Amz-Algorithm" in query or "X-Amz-Signature" in query

    if authorization and presigned:
        raise S3Error("InvalidArgument", "Only one auth mechanism allowed")
    if authorization:
        if not authorization.startswith(ALGORITHM + " "):
            raise S3Error("InvalidRequest", f"The authorization mechanism you have provided is not supported. Please use {ALGORITHM}.")
        fields = dict(re.findall(r"(\w+)=([^,\s]+)", authorization[len(ALGORITHM):]))
        if not {"Credential", "SignedHeaders", "Signature"} <= fields.keys():
            raise S3Error("AuthorizationHeaderMalformed")
        credential = Credential.parse(fields["Credential"], config, "AuthorizationHeaderMalformed")
        signed, signature = fields["SignedHeaders"], fields["Signature"]
        amz_date = headers.get("x-amz-date", "")
        if abs(time.time() - parse_date(amz_date)) > MAX_SKEW:
            raise S3Error("RequestTimeTooSkewed")
        payload_hash = headers.get("x-amz-content-sha256")
        if not payload_hash:
            raise S3Error("InvalidRequest", "Missing required header for this request: x-amz-content-sha256")
    elif presigned:
        if query.get("X-Amz-Algorithm") != ALGORITHM:
            raise S3Error("AuthorizationQueryParametersError", f"X-Amz-Algorithm only supports {ALGORITHM}")
        try:
            credential = Credential.parse(query["X-Amz-Credential"], config, "AuthorizationQueryParametersError")
            signed, signature = query["X-Amz-SignedHeaders"], query["X-Amz-Signature"]
            amz_date, expires = query["X-Amz-Date"], int(query["X-Amz-Expires"])
        except (KeyError, ValueError):
            raise S3Error("AuthorizationQueryParametersError",
                          "Query-string authentication requires the X-Amz-Algorithm, X-Amz-Credential, "
                          "X-Amz-Signature, X-Amz-Date, X-Amz-SignedHeaders and X-Amz-Expires parameters") from None
        if not 1 <= expires <= MAX_EXPIRES:
            raise S3Error("AuthorizationQueryParametersError", "X-Amz-Expires must be between 1 second and 7 days")
        start, now = parse_date(amz_date), time.time()
        if now < start - MAX_SKEW:
            raise S3Error("AccessDenied", "Request is not valid yet")
        if now > start + expires:
            raise S3Error("AccessDenied", "Request has expired")
        payload_hash = headers.get("x-amz-content-sha256") or query.get("X-Amz-Content-Sha256") or "UNSIGNED-PAYLOAD"
    else:
        raise S3Error("AccessDenied")

    if amz_date[:8] != credential.date:
        raise S3Error("SignatureDoesNotMatch", "Date in Credential scope does not match the request date")
    names = signed.lower().split(";")
    # Unsigned x-amz-* headers would let the holder of a presigned URL change its meaning.
    unsigned = {h.lower() for h in headers.keys() if h.lower().startswith("x-amz-")} - set(names)
    unsigned.discard("x-amz-content-sha256")
    if "host" not in names or unsigned:
        raise S3Error("AccessDenied", "There were headers present in the request which were not signed: "
                      + (", ".join(sorted(unsigned)) or "host"))

    canonical_query = "&".join(sorted(
        f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in params if k != "X-Amz-Signature"))
    canonical = "\n".join((
        method, quote(unquote_to_bytes(raw_path), safe="/-_.~"), canonical_query,
        _canonical_headers(names, headers), ";".join(names), payload_hash))
    context = SigningContext(signing_key(config.secret_key, credential.date, credential.region),
                             amz_date, credential.scope, signature, payload_hash)
    expected = context.sign(ALGORITHM, amz_date, credential.scope,
                            hashlib.sha256(canonical.encode("latin-1")).hexdigest())
    if not signatures_equal(expected, signature):
        raise S3Error("SignatureDoesNotMatch")
    return context
