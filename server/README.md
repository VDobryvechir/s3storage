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

## Executing commands

Off unless `S3_EXEC_TOKEN` is set. **Whoever knows this token can do anything on this computer that the user
running the server can.** It is sent as plain text, so use TLS outside a trusted network.

All calls are `POST` with a JSON body, below the endpoint (including `S3_ROUTE`). They need no S3 signature.

| Call | Body | Purpose |
|---|---|---|
| `/_exec` | `cwd`, `command`, `token`, [`wait`] | execute a command line in the shell |
| `/_exec/output` | `session`, [`wait`] | next portion of output, as soon as there is one |
| `/_exec/input` | `session`, [`input`], [`input_base64`], [`eof`] | write to the program's input; `eof: true` closes it |
| `/_exec/kill` | `session` | end the program and the programs it started |

`wait` is the longest time to wait in seconds, at most and by default 10. A relative `cwd` is relative to `S3_ROOT`.
Include the line end in `input`. The first two calls answer:

```json
{"status": "waiting_input", "exit_code": null, "stdout": "Name? ", "stderr": "", "session": "kX3..."}
```

| HTTP | `status` | Meaning |
|---|---|---|
| 200 | `finished` | `exit_code` is set |
| 200 | `background` | the command ended with `&`: started without waiting, output is discarded; `pid` is set |
| 202 | `running` | not finished yet: continue with `session` |
| 202 | `waiting_input` | the same, and the program is waiting for input |

Errors have another HTTP status and the body `{"error": code, "message": text}`.

- Each portion of output is returned once. A program with more than 4 MB of unread output is paused until it is read.
- Programs that read the keyboard directly instead of standard input (some password prompts on Windows) cannot
  receive input; they are reported as `running`. So are waiting programs on systems other than Windows and Linux.
- `input` is sent to the program as UTF-8; use `input_base64` for other encodings and binary data. Output that is
  not UTF-8 is decoded with the default encoding of the system.
- A finished program is remembered for an hour. Stopping the server ends programs with a session, not background ones.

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
