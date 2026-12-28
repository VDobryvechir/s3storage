import hashlib
import io
import os

import pytest
from boto3.s3.transfer import TransferConfig

from s3server import handler

MB = 1024 * 1024


def start(s3, bucket, key="k", **kw):
    return s3.create_multipart_upload(Bucket=bucket, Key=key, **kw)["UploadId"]


def test_transfer_manager(s3, bucket, server):
    data = os.urandom(40 * MB + 123)
    config = TransferConfig(multipart_threshold=8 * MB, multipart_chunksize=8 * MB, max_concurrency=6)
    s3.upload_fileobj(io.BytesIO(data), bucket, "dir/big.bin", Config=config, ExtraArgs={"Metadata": {"a": "b"}})
    out = io.BytesIO()
    s3.download_fileobj(bucket, "dir/big.bin", out, Config=config)
    assert out.getvalue() == data
    r = s3.head_object(Bucket=bucket, Key="dir/big.bin", ChecksumMode="ENABLED")
    md5s = b"".join(hashlib.md5(data[i:i + 8 * MB]).digest() for i in range(0, len(data), 8 * MB))
    assert r["ETag"] == f'"{hashlib.md5(md5s).hexdigest()}-6"' and r["Metadata"] == {"a": "b"}
    assert r["ChecksumType"] == "COMPOSITE" and r["ChecksumCRC32"].endswith("-6")
    part = s3.get_object(Bucket=bucket, Key="dir/big.bin", PartNumber=2)
    assert part["PartsCount"] == 6 and part["Body"].read() == data[8 * MB:16 * MB]
    a = s3.get_object_attributes(Bucket=bucket, Key="dir/big.bin", ObjectAttributes=["ObjectParts", "ObjectSize", "Checksum"])
    assert a["ObjectSize"] == len(data) and a["ObjectParts"]["TotalPartsCount"] == 6
    s3.copy({"Bucket": bucket, "Key": "dir/big.bin"}, bucket, "copy.bin", Config=config)
    assert s3.get_object(Bucket=bucket, Key="copy.bin")["Body"].read() == data
    assert os.listdir(server.storage.parts) == [] and os.listdir(server.storage.tmp) == []


@pytest.mark.parametrize("algorithm", ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"])
@pytest.mark.parametrize("kind", ["FULL_OBJECT", "COMPOSITE"])
def test_checksums(s3, bucket, code, algorithm, kind):
    data, field = os.urandom(5 * MB) + b"tail", f"Checksum{algorithm}"
    full = s3.put_object(Bucket=bucket, Key="single", Body=data, ChecksumAlgorithm=algorithm)[field]
    r = s3.get_object(Bucket=bucket, Key="single", ChecksumMode="ENABLED")
    assert r["Body"].read() == data and r[field] == full
    assert code(s3.put_object, Bucket=bucket, Key="bad", Body=b"other", **{field: full}) == "BadDigest"
    create = dict(ChecksumAlgorithm=algorithm, ChecksumType=kind)
    if (algorithm.startswith("SHA") and kind == "FULL_OBJECT") or (algorithm == "CRC64NVME" and kind == "COMPOSITE"):
        assert code(s3.create_multipart_upload, Bucket=bucket, Key="k", **create) == "InvalidRequest"
        return
    uid = start(s3, bucket, **create)
    parts = []
    for n, body in ((1, data[:5 * MB]), (2, b"tail")):
        r = s3.upload_part(Bucket=bucket, Key="k", UploadId=uid, PartNumber=n, Body=body, ChecksumAlgorithm=algorithm)
        parts.append({"PartNumber": n, "ETag": r["ETag"], field: r[field]})
    r = s3.complete_multipart_upload(Bucket=bucket, Key="k", UploadId=uid, MultipartUpload={"Parts": parts})
    assert r[field] == full if kind == "FULL_OBJECT" else r[field].endswith("-2")
    r = s3.get_object(Bucket=bucket, Key="k", ChecksumMode="ENABLED")
    assert r["ChecksumType"] == kind and r["Body"].read() == data


def test_errors_and_listing(s3, bucket, code, server):
    uid = start(s3, bucket)
    args = dict(Bucket=bucket, Key="k", UploadId=uid)
    etags = [s3.upload_part(PartNumber=n, Body=b"x" * n, **args)["ETag"] for n in (1, 2, 3)]
    done = lambda *ns, etag=None: {"Parts": [{"PartNumber": n, "ETag": etag or etags[n - 1]} for n in ns]}
    complete = s3.complete_multipart_upload
    assert code(complete, MultipartUpload=done(1, 2), **args) == "EntityTooSmall"
    assert code(complete, MultipartUpload=done(2, 1), **args) == "InvalidPartOrder"
    assert code(complete, MultipartUpload=done(1, etag='"bad"'), **args) == "InvalidPart"
    assert code(s3.upload_part, PartNumber=10001, Body=b"", **args) == "InvalidArgument"
    assert code(s3.upload_part, PartNumber=1, Body=b"", **{**args, "UploadId": "zz"}) == "NoSuchUpload"
    pages = list(s3.get_paginator("list_parts").paginate(PaginationConfig={"PageSize": 2}, **args))
    assert [p["PartNumber"] for page in pages for p in page["Parts"]] == [1, 2, 3] and len(pages) == 2
    others = [start(s3, bucket, k) for k in ("a/1", "a/2", "k", "z")]
    pages = s3.get_paginator("list_multipart_uploads").paginate(Bucket=bucket, PaginationConfig={"PageSize": 1})
    assert sorted(u["UploadId"] for p in pages for u in p.get("Uploads", [])) == sorted(others + [uid])
    r = s3.list_multipart_uploads(Bucket=bucket, Delimiter="/")
    assert r["CommonPrefixes"] == [{"Prefix": "a/"}] and len(r["Uploads"]) == 3
    s3.upload_part(PartNumber=1, Body=b"again", **args)
    s3.abort_multipart_upload(**args)
    assert code(s3.list_parts, **args) == "NoSuchUpload"
    assert os.listdir(server.storage.parts) == []
    s3.delete_bucket(Bucket=bucket)


def test_slow_completion_keeps_connection_alive(s3, bucket, code, server, monkeypatch):
    """Success and failure must both be reported after the early 200."""
    import time
    from s3server.errors import S3Error
    monkeypatch.setattr(handler, "KEEPALIVE_AFTER", 0.1)
    original = server.storage.complete_upload
    fail = [False]

    def slow(*args):
        time.sleep(0.5)
        if fail[0]:
            raise S3Error("PreconditionFailed")
        return original(*args)
    monkeypatch.setattr(server.storage, "complete_upload", slow)
    uid = start(s3, bucket)
    etag = s3.upload_part(Bucket=bucket, Key="k", UploadId=uid, PartNumber=1, Body=b"1")["ETag"]
    args = dict(Bucket=bucket, Key="k", UploadId=uid, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})
    fail[0] = True
    assert code(s3.complete_multipart_upload, **args) == "PreconditionFailed"
    fail[0] = False
    assert s3.complete_multipart_upload(**args)["ETag"].endswith('-1"')
    assert s3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"1"
