"""Starts a proxy server and a proxy client in this process."""
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for folder in ("server-proxy", "client-proxy", "server/tests"):
    sys.path.insert(0, str(ROOT / folder))

import proxy_client  # noqa: E402
import proxy_server  # noqa: E402

SECRET = "proxy-secret"


@contextmanager
def running_proxy(target, client=True, secret=SECRET, workers=16, **options):
    server = proxy_server.Server(proxy_server.Config(SECRET, port=0, **options))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    server.url = f"http://127.0.0.1:{server.server_port}"
    agent = proxy_client.Client(proxy_client.Config(server.url, target, secret, poll_interval=0.05,
                                                    busy_interval=0.01, workers=workers, timeout=20))
    server.start_client = threading.Thread(target=agent.run, daemon=True).start
    if client:
        server.start_client()
    yield server
    agent.stopped = True
    server.shutdown()
    server.server_close()
