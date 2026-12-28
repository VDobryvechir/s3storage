"""Runs ../../server/tests/test_multipart.py through the proxy."""
import pytest
from proxy_setup import running_proxy

from conftest import *  # noqa: F401,F403,E402  (fixtures of the S3 server tests)
from conftest import server as _server
from test_multipart import *  # noqa: F401,F403,E402

s3_server = _server


@pytest.fixture(scope="module")
def server(s3_server):
    with running_proxy(f"http://127.0.0.1:{s3_server.server_port}") as proxy:
        s3_server.url, s3_server.server_port = proxy.url + "/s3", proxy.server_port
        yield s3_server
