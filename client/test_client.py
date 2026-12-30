import os
import socket
import subprocess
import sys
import time
import zlib
from pathlib import Path

import boto3
import pytest

HERE = Path(__file__).resolve().parent


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    settings = {**os.environ, "S3_ROOT": str(tmp_path_factory.mktemp("root")), "S3_ACCESS_KEY": "a", "S3_SECRET_KEY": "b",
                "S3_HOST": "127.0.0.1", "S3_PORT": str(port), "S3_ROUTE": "/s3", "PYTHONUTF8": "1",
                "S3_ENDPOINT": f"http://127.0.0.1:{port}/s3", "S3_REGION": "us-east-1", "S3_EXEC_TOKEN": "t"}
    # The real interpreter: a Windows venv launcher would leave the server running.
    python = getattr(sys, "_base_executable", sys.executable)
    server = subprocess.Popen([python, str(HERE.parent / "server" / "server.py"), "none"], env=settings)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            break
        except OSError:
            time.sleep(0.1)
    yield settings
    server.terminate()
    server.wait()


@pytest.fixture
def client(env, tmp_path):
    def call(*args, code=0):
        r = subprocess.run([sys.executable, str(HERE / "client.py"), *map(str, args)], env=env, cwd=tmp_path,
                           capture_output=True, encoding="utf-8")
        assert r.returncode == code, r.stdout + r.stderr
        assert "Traceback" not in r.stderr
        return r.stdout + r.stderr
    return call


def tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() if p.is_file() else None for p in Path(root).rglob("*")}


def test_folder_round_trip(client, tmp_path):
    src = tmp_path / "src"
    for name, data in {"a.txt": b"a", "empty.bin": b"", "sub/b c+%&.txt": b"b", "sub/deep/er/日本 é.txt": b"c",
                       "big.bin": os.urandom(40 * 1024 * 1024 + 5)}.items():
        (src / name).parent.mkdir(parents=True, exist_ok=True)
        (src / name).write_bytes(data)
    (src / "nothing" / "here").mkdir(parents=True)
    for i in range(50):
        (src / "sub" / f"{i}.dat").write_bytes(bytes([i]) * i)
    assert "Created bucket" in client("upload", "src", "folders/x/y")
    client("upload", "src/", "s3://folders/x/y/")       # repeating does not nest
    client("download", "folders/x/y")
    client("download", "folders/x/y/", "other/place")
    client("download", "folders/x/y", "other/place")
    assert tree(tmp_path / "y") == tree(src) == tree(tmp_path / "other/place")
    client("upload", src, "whole")
    client("download", "whole")
    assert tree(tmp_path / "whole") == tree(src)


def test_single_files(client, tmp_path):
    (tmp_path / "f.txt").write_bytes(b"data")
    client("upload", "f.txt", "files")
    client("upload", "f.txt", "files/dir/")
    client("upload", "f.txt", "files/dir/renamed.txt")
    (tmp_path / "out").mkdir()
    client("download", "files/f.txt", "out")
    client("download", "files/dir/f.txt", "new/")
    client("download", "files/dir/renamed.txt", "new/x.txt")
    client("download", "files/dir/renamed.txt")
    for name in ("out/f.txt", "new/f.txt", "new/x.txt", "renamed.txt"):
        assert (tmp_path / name).read_bytes() == b"data"


def test_long_paths(client, tmp_path):
    key = "/".join(["d" * 50] * 7) + "/f.txt"
    (tmp_path / "f.txt").write_bytes(b"deep")
    client("upload", "f.txt", f"long/{key}")
    client("download", "long", "deep")
    client("upload", "deep", "long2")
    client("download", f"long2/{key}", "back.txt")
    assert (tmp_path / "back.txt").read_bytes() == b"deep"


def test_unsafe_names_do_not_escape(client, env, tmp_path):
    s3 = boto3.client("s3", endpoint_url=env["S3_ENDPOINT"], aws_access_key_id="a", aws_secret_access_key="b", region_name="us-east-1")
    s3.create_bucket(Bucket="unsafe")
    bad = ["p/../../evil", "p//abs", "p/./dot"] + (["p/..\\..\\evil", "p/C:evil", "p/nul", "p/Good"] if os.name == "nt" else [])
    for key in ["p/good", *bad]:
        s3.put_object(Bucket="unsafe", Key=key, Body=b"x")
    before = set(os.listdir(tmp_path.parent))
    output = client("download", "unsafe/p", "in/here", code=1)
    assert output.count("FAILED") == len(bad) and "1 copied" in output
    assert len(tree(tmp_path / "in" / "here")) == 1 and os.listdir(tmp_path) == ["in"]
    assert os.listdir(tmp_path / "in") == ["here"] and set(os.listdir(tmp_path.parent)) == before


def test_errors(client, env, tmp_path):
    (tmp_path / "f").write_bytes(b"")
    assert "No such file" in client("upload", "missing", "bkt", code=1)
    assert "NoSuchBucket" in client("download", "no-bucket", code=1)
    client("upload", "f", "bkt-errors")
    assert "No such file" in client("download", "bkt-errors/none", code=1)
    good, env["S3_SECRET_KEY"] = env["S3_SECRET_KEY"], "wrong"
    try:
        client("upload", "f", "bkt-errors", code=1)
    finally:
        env["S3_SECRET_KEY"] = good


def test_exec(env, tmp_path):
    def run(code, stdin=b"", token="t"):
        (tmp_path / "s.py").write_text(code)
        command = subprocess.list2cmdline([sys.executable, "s.py"])
        r = subprocess.run([sys.executable, str(HERE / "client.py"), "exec", str(tmp_path), command],
                           env={**env, "S3_EXEC_TOKEN": token}, input=stdin, capture_output=True, timeout=60)
        assert b"Traceback" not in r.stderr and b"Fatal" not in r.stderr, r.stderr
        return r.returncode, r.stdout, r.stderr

    end = os.linesep.encode()
    assert run("import sys; print('out'); print('err', file=sys.stderr); sys.exit(7)") == (7, b"out" + end, b"err" + end)
    data = os.urandom(3_000_000)
    code = "import sys, zlib; print(zlib.crc32(sys.stdin.buffer.read()))"
    assert run(code, data) == (0, str(zlib.crc32(data)).encode() + end, b"")
    assert run("import time; time.sleep(3); print(1)")[:2] == (0, b"1" + end)
    code, _, err = run("print(1)", token="wrong")
    assert code == 1 and b"Wrong token" in err


@pytest.mark.skipif(os.name != "nt", reason="junctions")
def test_linked_folder_is_skipped(client, tmp_path):
    import _winapi
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "f").write_bytes(b"1")
    _winapi.CreateJunction(str(tmp_path / "src"), str(tmp_path / "src" / "loop"))
    assert "SKIPPED" in client("upload", "src", "links")
    client("download", "links", "out")
    assert tree(tmp_path / "out") == {"f": b"1"}
