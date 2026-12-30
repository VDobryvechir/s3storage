import base64
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

TOKEN = "exec-token"


@pytest.fixture(scope="module", autouse=True)
def enabled(server):
    server.config.exec_token = TOKEN


@pytest.fixture
def call(server):
    def call(operation="", method="POST", raw=None, **values):
        data = json.dumps(values).encode() if raw is None else raw
        request = urllib.request.Request(f"{server.url}/_exec{operation}", data if method == "POST" else None,
                                         {"Origin": "http://x"}, method=method)
        try:
            with urllib.request.urlopen(request, timeout=30) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)
    return call


@pytest.fixture
def run(call, tmp_path):
    def run(command, **values):
        return call(**{"token": TOKEN, "cwd": str(tmp_path), "command": command, **values})
    return run


@pytest.fixture
def py(tmp_path):
    """Command line that runs Python code."""
    def py(code):
        script = tmp_path / f"s{len(os.listdir(tmp_path))}.py"
        script.write_text(code, encoding="utf-8")
        return subprocess.list2cmdline([sys.executable, "-X", "utf8", str(script)])
    return py


def collect(call, session):
    """Read until the program ends."""
    out = err = ""
    while True:
        status, r = call("/output", session=session)
        assert status in (200, 202), r
        out, err = out + r["stdout"], err + r["stderr"]
        if r["status"] == "finished":
            return out, err, r["exit_code"]


def test_finished(run, py, tmp_path):
    status, r = run(py("import sys, os; print(os.getcwd(), 'é日'); print('bad', file=sys.stderr); sys.exit(3)"))
    assert (status, r["status"], r["exit_code"], r["session"]) == (200, "finished", 3, None)
    assert r["stdout"].split() == [str(tmp_path), "é日"] and r["stderr"].strip() == "bad"


def test_shell_syntax(run):
    status, r = run("echo one&& echo two| sort")
    assert status == 200 and r["stdout"].split() == ["one", "two"]
    status, r = run("no-such-program-x")
    assert status == 200 and r["exit_code"] != 0 and r["stderr"]
    assert run("echo Привіт")[1]["stdout"].strip() == "Привіт"
    assert run('echo "a & b" c')[1]["stdout"].split()[-1] == "c"
    assert run("exit 5")[1]["exit_code"] == 5


def test_relative_folder(run, server):
    (server.root / "sub").mkdir()
    assert run("cd" if os.name == "nt" else "pwd", cwd="sub")[1]["stdout"].strip() == str(server.root / "sub")


def test_background(run, py, tmp_path):
    started = time.monotonic()
    status, r = run(py("import time; time.sleep(2); open('done', 'w').close()") + "  & ")
    assert (status, r["status"], r["session"]) == (200, "background", None) and r["pid"]
    assert time.monotonic() - started < 1.5 and not (tmp_path / "done").exists()
    for _ in range(100):
        if (tmp_path / "done").exists():
            return
        time.sleep(0.1)
    raise AssertionError("the background program did not run")


def test_long_running(run, call, py):
    started = time.monotonic()
    status, r = run(py("import time; print('a', flush=True); time.sleep(11.5); print('b')"))
    assert 9.5 < time.monotonic() - started < 11.3
    assert (status, r["status"], r["exit_code"], r["stdout"].strip()) == (202, "running", None, "a")
    out, _, code = collect(call, r["session"])
    assert (out.strip(), code) == ("b", 0)
    assert call("/output", session=r["session"])[1]["exit_code"] == 0       # still known


def test_input(run, call, py):
    started = time.monotonic()
    status, r = run(py("a = input('Name? '); b = input('Age? '); print(a, b)"))
    assert (status, r["status"], r["stdout"]) == (202, "waiting_input", "Name? ")
    assert time.monotonic() - started < 6
    session = r["session"]
    assert call("/input", session=session, input="Zoë\n")[0] == 200
    out = ""
    while r["status"] != "waiting_input" or not out:
        r = call("/output", session=session)[1]
        out += r["stdout"]
    assert out == "Age? "
    call("/input", session=session, input_base64=base64.b64encode(b"42\n").decode())
    out, _, code = collect(call, session)
    assert out.split() == ["Zoë", "42"] and code == 0
    assert call("/input", session=session, input="x")[1]["error"] == "Finished"


def test_shell_input(run, call):
    """The shell itself reads, not a program started by it."""
    status, r = run("set /p X=? && call echo [%X%]" if os.name == "nt" else "read X; echo [$X]")
    assert status == 202 and r["status"] == "waiting_input"
    call("/input", session=r["session"], input="Привіт é\n")
    assert "[Привіт é" in collect(call, r["session"])[0]


def test_end_of_input(run, call, py):
    r = run(py("import sys; print(len(sys.stdin.read()))"))[1]
    assert r["status"] == "waiting_input"
    data = "x" * 1_000_000
    assert call("/input", session=r["session"], input=data)[0] == 200
    assert call("/input", session=r["session"], input=data, eof=True)[0] == 200
    assert collect(call, r["session"])[0].strip() == "2000000"


def test_unread_input_is_not_waiting(run, call, py):
    r = run(py("import time; time.sleep(4); print(input())"), wait=0)[1]
    assert r["status"] == "running"
    call("/input", session=r["session"], input="late\n")
    r = call("/output", session=r["session"], wait=2)[1]
    assert r["status"] == "running"
    assert collect(call, r["session"])[0].strip() == "late"


def test_big_output(run, call, py):
    status, r = run(py("import sys\nfor i in range(150000): print(i, 'é' * 50)\nprint('end', file=sys.stderr)"))
    assert status == 202
    out, err, code = collect(call, r["session"])
    lines = (r["stdout"] + out).splitlines()
    assert lines == [f"{i} {'é' * 50}" for i in range(150000)]
    assert ((r["stderr"] + err).strip(), code) == ("end", 0)


def test_kill(run, call, py):
    r = run(py("import time; time.sleep(60)"), wait=0.5)[1]
    assert call("/kill", session=r["session"])[0] == 200
    started = time.monotonic()
    assert collect(call, r["session"])[2] != 0 and time.monotonic() - started < 5


def test_left_over_program_does_not_block(run, py):
    command = py("import time; time.sleep(6)")
    started = time.monotonic()
    r = run(f"start /b {command}" if os.name == "nt" else f"{command} & echo x")[1]
    assert r["status"] == "finished" and time.monotonic() - started < 5


def test_errors(run, call, server, tmp_path):
    for values in ({"token": "wrong"}, {"token": ""}, {"token": "é"}):
        assert run("echo x>file", **values)[0] == 403
    assert not (tmp_path / "file").exists()
    assert run("echo", token=None)[0] == 400
    assert run("echo", cwd=str(tmp_path / "none"))[1]["error"] == "NoSuchFolder"
    assert run("echo", cwd="a\0b")[0] == 400
    assert run("echo a\0b")[0] == 400
    assert run("&")[0] == run(" ")[0] == 400
    assert run("echo", wait="1")[0] == 400
    assert call(raw=b"[]")[0] == call(raw=b"\xff")[0] == 400
    assert call("/output", session="none")[0] == 404
    assert call("/other")[0] == 404
    assert call(method="GET")[0] == 405
    server.config.exec_token = ""
    try:
        assert run("echo", token="")[1]["error"] == "Disabled"
    finally:
        server.config.exec_token = TOKEN
