"""Authentication, wire formats and other things boto3 does not exercise by itself."""
import base64
import hashlib
import http.client
import json
import socket
import time
import zlib
from urllib.parse import urlsplit

import pytest
from conftest import ACCESS, SECRET

from s3server import auth


def request(url, method="GET", body=None, headers=None):
    u = urlsplit(url)
    c = http.client.HTTPConnection(u.hostname, u.port, timeout=20)
    c.request(method, u.path + ("?" + u.query if u.query else ""), body=body, headers=headers or {})
    r = c.getresponse()
    result = r.status, r.read(), r.headers
    c.close()
    return result


def signed_headers(server, method, path, payload_hash, extra=None, when=None):
    amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(when or time.time()))
    headers = {"host": f"127.0.0.1:{server.server_port}", "x-amz-date": amz_date,
               "x-amz-content-sha256": payload_hash, **(extra or {})}
    names = sorted(headers)
    canonical = "\n".join([method, path, "", *(f"{n}:{headers[n]}" for n in names), "", ";".join(names), payload_hash])
    scope = f"{amz_date[:8]}/us-east-1/s3/aws4_request"
    ctx = auth.SigningContext(auth.signing_key(SECRET, amz_date[:8], "us-east-1"), amz_date, scope, "", payload_hash)
    ctx.signature = ctx.sign(auth.ALGORITHM, amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest())
    headers["Authorization"] = (f"{auth.ALGORITHM} Credential={ACCESS}/{scope}, SignedHeaders={';'.join(names)}, "
                                f"Signature={ctx.signature}")
    return headers, ctx


def test_authentication(server, make_client, s3, bucket, code):
    assert request(server.url + "/")[0] == 403
    assert code(make_client(secret="wrong").list_buckets) == "SignatureDoesNotMatch"
    headers, _ = signed_headers(server, "GET", "/s3/", "UNSIGNED-PAYLOAD")
    assert request(server.url + "/", headers=headers)[0] == 200
    headers, _ = signed_headers(server, "GET", "/s3/", "UNSIGNED-PAYLOAD", when=time.time() - 3600)
    assert b"RequestTimeTooSkewed" in request(server.url + "/", headers=headers)[1]
    assert request(server.url.removesuffix("/s3") + "/other")[0] == 400


def test_presigned(server, s3, bucket):
    params = {"Bucket": bucket, "Key": "ü +/x"}
    put = s3.generate_presigned_url("put_object", params)
    assert request(put, "PUT", b"data")[0] == 200
    get = s3.generate_presigned_url("get_object", {**params, "ResponseContentDisposition": 'attachment; filename="é.txt"\r\nX: y'})
    status, body, headers = request(get)
    assert (status, body) == (200, b"data") and "attachment" in headers["Content-Disposition"] and "X" not in headers
    assert request(get, "DELETE")[0] == 403
    assert request(get.replace("%20", "%21"))[0] == 403
    assert b"not signed" in request(put, "PUT", b"", {"x-amz-copy-source": f"{bucket}/other"})[1]
    short = s3.generate_presigned_url("get_object", params, ExpiresIn=1)
    time.sleep(2.1)
    assert b"expired" in request(short)[1]


def test_virtual_host(server, bucket, s3):
    s3.put_object(Bucket=bucket, Key="k", Body=b"v")
    headers, _ = signed_headers(server, "GET", "/s3/k", "UNSIGNED-PAYLOAD", {"host": f"{bucket}.s3.test"})
    assert request(server.url + "/k", headers=headers)[:2] == (200, b"v")


@pytest.mark.parametrize("trailer", [False, True])
@pytest.mark.parametrize("tamper", [None, "data", "trailer"])
def test_signed_chunks(server, s3, bucket, trailer, tamper):
    if tamper == "trailer" and not trailer:
        pytest.skip("no trailer")
    data = bytes(range(256)) * 600
    kind = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" + ("-TRAILER" if trailer else "")
    extra = {"content-encoding": "aws-chunked", "x-amz-decoded-content-length": str(len(data))}
    if trailer:
        extra["x-amz-trailer"] = "x-amz-checksum-crc32"
    headers, ctx = signed_headers(server, "PUT", f"/s3/{bucket}/k", kind, extra)
    previous, body, empty = ctx.signature, b"", hashlib.sha256(b"").hexdigest()
    for chunk in (data[:65536], data[65536:131072], data[131072:], b""):
        previous = ctx.sign("AWS4-HMAC-SHA256-PAYLOAD", ctx.amz_date, ctx.scope, previous, empty, hashlib.sha256(chunk).hexdigest())
        body += b"%x;chunk-signature=%s\r\n" % (len(chunk), previous.encode()) + chunk + (b"\r\n" if chunk else b"")
    if trailer:
        line = f"x-amz-checksum-crc32:{base64.b64encode(zlib.crc32(data).to_bytes(4, 'big')).decode()}\n"
        previous = ctx.sign("AWS4-HMAC-SHA256-TRAILER", ctx.amz_date, ctx.scope, previous, hashlib.sha256(line.encode()).hexdigest())
        if tamper == "trailer":
            previous = "0" * 64
        body += line.strip().encode() + b"\r\nx-amz-trailer-signature:" + previous.encode() + b"\r\n"
    body += b"\r\n"
    if tamper == "data":
        body = body.replace(b"\x10\x11\x12", b"\x10\x11\x13", 1)
    status, text, _ = request(server.url + f"/{bucket}/k", "PUT", body, headers)
    if tamper:
        assert status == 403 and b"SignatureDoesNotMatch" in text
        assert "Contents" not in s3.list_objects_v2(Bucket=bucket)
    else:
        assert status == 200, text
        r = s3.get_object(Bucket=bucket, Key="k")
        assert r["Body"].read() == data and "ContentEncoding" not in r


def test_payload_integrity(server, s3, bucket):
    path = f"/s3/{bucket}/k"
    headers, _ = signed_headers(server, "PUT", path, hashlib.sha256(b"abc").hexdigest())
    assert b"XAmzContentSHA256Mismatch" in request(server.url + f"/{bucket}/k", "PUT", b"abd", headers)[1]
    headers, _ = signed_headers(server, "PUT", path, "UNSIGNED-PAYLOAD")
    md5 = {"Content-MD5": base64.b64encode(hashlib.md5(b"x").digest()).decode()}
    assert b"BadDigest" in request(server.url + f"/{bucket}/k", "PUT", b"abc", {**headers, **md5})[1]
    # HTTP chunked transfer encoding
    assert request(server.url + f"/{bucket}/k", "PUT", iter([b"ab", b"c"]), headers)[0] == 200
    assert s3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"abc"
    # Disconnect in the middle of an upload keeps the old object
    with socket.create_connection(("127.0.0.1", server.server_port)) as c:
        head = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
        c.sendall(f"PUT {path} HTTP/1.1\r\n{head}Content-Length: 1000\r\n\r\npartial".encode())
    time.sleep(0.3)
    assert s3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"abc"


def test_expect_continue_rejected_before_body(server):
    with socket.create_connection(("127.0.0.1", server.server_port), timeout=5) as c:
        c.sendall(b"PUT /s3/b/k HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 99999999\r\n\r\n")
        reply = b""
        while data := c.recv(65536):
            reply += data
    assert reply.startswith(b"HTTP/1.1 403")


def test_cors(server, s3, bucket):
    s3.put_object(Bucket=bucket, Key="k", Body=b"v")
    url = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "k"})
    preflight = {"Origin": "https://app.example.com", "Access-Control-Request-Method": "PUT",
                 "Access-Control-Request-Headers": "content-type,x-amz-date"}
    assert request(url, "OPTIONS", headers=preflight)[0] == 403
    rule = {"AllowedOrigins": ["https://*.example.com"], "AllowedMethods": ["GET", "PUT"], "AllowedHeaders": ["*"],
            "ExposeHeaders": ["ETag"], "MaxAgeSeconds": 60}
    s3.put_bucket_cors(Bucket=bucket, CORSConfiguration={"CORSRules": [rule]})
    assert s3.get_bucket_cors(Bucket=bucket)["CORSRules"] == [rule]
    status, _, h = request(url, "OPTIONS", headers=preflight)
    assert status == 200 and h["Access-Control-Allow-Origin"] == "https://app.example.com"
    assert request(url, headers={"Origin": "https://app.example.com"})[2]["Access-Control-Expose-Headers"] == "ETag"
    assert "Access-Control-Allow-Origin" not in request(url, headers={"Origin": "https://evil.com"})[2]


def form(fields, data, filename="photo.jpg"):
    b = "XbOuNdArY"
    body = "".join(f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n' for k, v in fields.items())
    body += f'--{b}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\nContent-Type: image/jpeg\r\n\r\n'
    return body.encode() + data + f"\r\n--{b}--\r\n".encode(), {"Content-Type": f"multipart/form-data; boundary={b}"}


def test_post_form(server, s3, bucket):
    data = b"\r\n--XbOuNdAr" + bytes(range(256)) * 5000 + b"\r\n"
    p = s3.generate_presigned_post(bucket, "up/${filename}", Fields={"Content-Type": "image/jpeg", "success_action_status": "201"},
                                   Conditions=[{"Content-Type": "image/jpeg"}, {"success_action_status": "201"},
                                               ["content-length-range", 1, 2_000_000]])
    status, body, _ = request(p["url"], "POST", *form(p["fields"], data))
    assert status == 201, body
    r = s3.get_object(Bucket=bucket, Key="up/photo.jpg")
    assert r["Body"].read() == data and r["ContentType"] == "image/jpeg"
    assert b"EntityTooSmall" in request(p["url"], "POST", *form(p["fields"], b""))[1]
    assert b"EntityTooLarge" in request(p["url"], "POST", *form(p["fields"], b"x" * 2_000_001))[1]
    for change in ({"key": "elsewhere"}, {"x-amz-meta-a": "b"}, {"policy": base64.b64encode(json.dumps({}).encode()).decode()}):
        assert request(p["url"], "POST", *form({**p["fields"], **change}, data))[0] == 403


def test_second_server_on_same_root_is_refused(server):
    from s3server.storage import Storage
    with pytest.raises(SystemExit):
        Storage(server.root)
