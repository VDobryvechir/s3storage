# Proxy server

Makes an HTTP server that cannot be reached from outside (such as the S3 server in `../server`) available at a
public address. It works together with `../client-proxy`, which runs next to that server and only makes
outgoing connections.

```
S3 client  -->  proxy server  <--polls--  proxy client  -->  S3 server
                /s3/...                                      /s3/...
```

A request to `/s3/...` is queued. The proxy client collects it, executes it locally and sends back the status,
headers and body, which the waiting caller receives.

## Run

Needs only Python 3.10+.

```
copy .env.example .env          # then set PROXY_SECRET
python proxy_server.py          # or: python proxy_server.py path/to/.env
```

Settings are described in `.env.example`. Environment variables override the file.

For the S3 server, set `S3_ROUTE=/s3` there and use `http://<proxy host>:8080/s3` as the endpoint. S3 clients
keep using the S3 credentials; they do not need `PROXY_SECRET`.

## Good to know

- Method, path, headers (including `Host`) and body are passed on unchanged, because S3 signatures cover them.
- Bodies are streamed, so size is not limited by memory or disk. The queue is in memory: restarting the proxy
  server ends the requests in progress.
- Each query is executed at most once. If the outcome is unknown, the caller gets an error and decides about retrying.
- Errors of the proxy itself: 503 no proxy client connected or queue full, 502 local server not reachable,
  504 no answer in time.
- `/_proxy/` is reserved for the proxy client.
- One proxy client at a time is expected. With several, each query goes to whichever asks first.
- WebSockets and other protocol upgrades are not supported.
- The server speaks plain HTTP, so `PROXY_SECRET` is readable on the network. On the internet, put it behind a
  TLS reverse proxy that keeps the `Host` header and path and does not buffer (nginx: `proxy_buffering off`,
  `proxy_request_buffering off`), and use `https://` in the client's `PROXY_SERVER`.

## Tests

They include the tests of the S3 server, run through the proxy.

```
pip install -r ../server/requirements-dev.txt
python -m pytest
```
