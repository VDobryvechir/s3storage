# S3-compatible file system server

Serves a folder over the Amazon S3 API. Works with boto3, AWS CLI, SDKs and other S3 clients.

## Run

```
pip install -r requirements.txt     # optional, speeds up CRC32C/CRC64NVME checksums
copy .env.example .env              # then set the folder and credentials
python server.py                    # or: python server.py path/to/.env
```

Settings are described in `.env.example`. Environment variables override the file.

```python
s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:9000", region_name="us-east-1",
                  aws_access_key_id="...", aws_secret_access_key="...",
                  config=Config(s3={"addressing_style": "path"}))
```

If `S3_ROUTE=/s3`, the endpoint is `http://127.0.0.1:9000/s3`.

## Storage

- `S3_ROOT/<bucket>/<key>` is an ordinary file. Files you add or edit there by hand are served too.
- Keys the file system cannot represent (`a:b`, `folder/`, `a` next to `a/b`, `A` next to `a` on Windows) and
  old versions go to `S3_ROOT/.s3server/blobs`. Metadata is in `S3_ROOT/.s3server/metadata.sqlite3`.
  Back up the whole folder, including `.s3server`.
- Links and junctions inside the folder are not followed. Only one server can use a folder at a time.
- Completing a multipart upload temporarily needs free space for a second copy of the object.
- Unfinished multipart uploads are kept until they are aborted.

## Supported

- Signature V4: headers, presigned URLs, signed/unsigned streaming chunks and trailers, browser POST forms
- Buckets: create, head, list, delete, location, versioning, CORS, tags
- Objects: put, get, head, delete, bulk delete, copy, tags, attributes, ranges, conditional reads and writes
- Multipart uploads, including part copy; listings (V1, V2, versions, uploads) with pagination
- Checksums: MD5, CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256
- Path-style and (with `S3_DOMAIN`) virtual-hosted-style addressing

## Not supported

These return `NotImplemented` instead of being silently ignored: bucket policies, lifecycle, replication,
notifications, website hosting, server-side encryption, Object Lock, S3 Select, restore, append.
ACLs behave like an AWS bucket with ACLs disabled: an `x-amz-acl` header on an upload has no effect.
Storage classes are only a label. There is one set of credentials with full access, and no Signature V2/V4A.

The server speaks plain HTTP. To expose it beyond a trusted network, put it behind a TLS reverse proxy that
passes the `Host` header and path through unchanged.

## Tests

```
pip install -r requirements-dev.txt
python -m pytest
```
