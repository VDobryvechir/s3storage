# Proxy client

Runs next to a local HTTP server and executes the requests that `../server-proxy` receives for it. See
`../server-proxy/README.md` for the whole picture.

Needs only Python 3.10+.

```
copy .env.example .env          # then set PROXY_SECRET, PROXY_SERVER and PROXY_TARGET
python proxy_client.py          # or: python proxy_client.py path/to/.env
```

- It asks for queries every `PROXY_POLL_INTERVAL` seconds (default 5), so the first request after a pause can
  take that long. While queries keep arriving it asks every `PROXY_BUSY_INTERVAL` seconds (default 0.2).
- Queries can only reach `PROXY_TARGET`, whatever the proxy server sends.
- If the proxy server is not reachable, it keeps trying.
- Stopping it with Ctrl+C aborts the queries in progress.
