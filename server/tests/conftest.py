import sys
import threading
from pathlib import Path

import boto3
import pytest
from botocore.config import Config as BotoConfig

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from s3server.config import Config  # noqa: E402
from s3server.handler import Server  # noqa: E402
from s3server.storage import Storage  # noqa: E402

ACCESS, SECRET = "test/access", "test-secret"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("root")
    storage = Storage(root, fsync=True)
    srv = Server(Config(root, ACCESS, SECRET, port=0, route="/s3", domain="s3.test"), storage)
    srv.root = root
    srv.url = f"http://127.0.0.1:{srv.server_port}/s3"
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.shutdown()
    srv.server_close()
    storage.close()


@pytest.fixture(scope="module")
def make_client(server):
    def make(secret=SECRET, **options):
        options.setdefault("s3", {"addressing_style": "path"})
        return boto3.client("s3", endpoint_url=server.url, aws_access_key_id=ACCESS, aws_secret_access_key=secret,
                            region_name="us-east-1",
                            config=BotoConfig(signature_version="s3v4", retries={"total_max_attempts": 1}, **options))
    return make


@pytest.fixture(scope="module")
def s3(make_client):
    return make_client()


@pytest.fixture
def bucket(s3, request):
    import re
    import uuid
    name = re.sub("[^a-z0-9]+", "-", request.node.name.lower()).strip("-")[:40] + "-" + uuid.uuid4().hex[:8]
    s3.create_bucket(Bucket=name)
    return name


@pytest.fixture
def code():
    """Calls a function that must fail; returns the S3 error code."""
    from botocore.exceptions import ClientError

    def call(function, **kwargs):
        with pytest.raises(ClientError) as e:
            function(**kwargs)
        return e.value.response["Error"]["Code"]
    return call
