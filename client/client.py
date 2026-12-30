"""Copy files and folders between this computer and an S3 server, and execute commands there.

  python client.py upload   LOCAL  BUCKET[/PATH]
  python client.py download BUCKET[/PATH]  [LOCAL]
  python client.py exec     FOLDER "COMMAND"
"""
import argparse
import base64
import json
import mimetypes
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

import boto3
from boto3.exceptions import Boto3Error
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

MB = 1024 * 1024
PART_CONCURRENCY = 4
WINDOWS = os.name == "nt"
WINDOWS_INVALID = re.compile(
    r'.*[<>:"|?*\\\x00-\x1f].*|.*[. ]|(con|prn|aux|nul|com[0-9¹²³]|lpt[0-9¹²³]|conin\$|conout\$) *(\..*)?', re.I | re.S)


class UserError(Exception):
    """A problem to show without a traceback."""


class Cancelled(Exception):
    pass


# ------------------------------------------------------------------ settings

def load_settings(env_file):
    values = {}
    if Path(env_file).is_file():
        for line in Path(env_file).read_text(encoding="utf-8-sig").splitlines():
            name, separator, value = line.strip().partition("=")
            if separator and not name.startswith("#"):
                values[name.strip()] = value.strip().strip("\"'")
    values.update({k: v for k, v in os.environ.items() if k.startswith("S3_")})
    missing = [n for n in ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY") if not values.get(n)]
    if missing:
        raise UserError(f"Missing settings: {', '.join(missing)} (see .env.example)")
    return values


def connect(settings, workers):
    return boto3.client(
        "s3", endpoint_url=settings["S3_ENDPOINT"], region_name=settings.get("S3_REGION") or "us-east-1",
        aws_access_key_id=settings["S3_ACCESS_KEY"], aws_secret_access_key=settings["S3_SECRET_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"mode": "standard", "total_max_attempts": 5},
                      max_pool_connections=workers * PART_CONCURRENCY + 2))


# --------------------------------------------------------------------- paths

def split_remote(remote):
    """'s3://bucket/a/b' or 'bucket/a/b' -> ('bucket', 'a/b')"""
    bucket, _, key = remote.removeprefix("s3://").partition("/")
    if not bucket:
        raise UserError("The remote path must start with a bucket name, for example: my-bucket/photos")
    return bucket, key


def long_path(path):
    """Absolute path; on Windows in the form that allows more than 260 characters."""
    path = os.path.abspath(path)
    if not WINDOWS or path.startswith("\\\\?\\"):
        return path
    return "\\\\?\\UNC\\" + path[2:] if path.startswith("\\\\") else "\\\\?\\" + path


def local_target(root, relative):
    """Local path for a key. Refuses names that would leave the folder or that
    this system cannot store."""
    parts = relative.split("/")
    for part in parts:
        if part in ("", ".", "..") or "\0" in part or (WINDOWS and WINDOWS_INVALID.fullmatch(part)):
            raise ValueError(f"'{part}' cannot be used as a file name on this computer")
    return os.path.join(root, *parts)


def is_link(path):
    return os.path.islink(path) or getattr(os.path, "isjunction", lambda p: False)(path)


# ------------------------------------------------------------------ transfer

def size_text(size):
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


class Progress:
    def __init__(self, total):
        self.total, self.done, self.lock = total, 0, threading.Lock()
        self.stop = threading.Event()
        self.live = sys.stdout.isatty()

    def add(self, count):
        """Called by boto3 from its transfer threads."""
        if self.stop.is_set():
            raise Cancelled("Cancelled")    # makes boto3 abort the transfer and clean up
        with self.lock:
            self.done += count

    def show(self):
        if self.live and self.total:
            percent = min(100, self.done * 100 // self.total)
            print(f"\r{percent:3d}%  {size_text(self.done)} of {size_text(self.total)}   ", end="", flush=True)

    def line(self, text, file=None):
        if self.live:
            print("\r" + " " * 50 + "\r", end="", flush=True)
        print(text, file=file or sys.stdout, flush=True)


def run(jobs, workers, failures=0):
    """Run (name, size, function(progress)) jobs. Returns the number of failures."""
    progress = Progress(sum(size for _, size, _ in jobs))
    succeeded = copied = 0
    pool = ThreadPoolExecutor(workers)
    pending = {pool.submit(function, progress): (name, size) for name, size, function in jobs}
    try:
        while pending:
            # The timeout keeps Ctrl+C responsive on Windows.
            finished, _ = wait(pending, timeout=0.3, return_when=FIRST_COMPLETED)
            for future in finished:
                name, size = pending.pop(future)
                try:
                    future.result()
                except (Boto3Error, BotoCoreError, ClientError, OSError, ValueError) as e:
                    failures += 1
                    progress.line(f"FAILED  {name}: {e}", sys.stderr)
                else:
                    succeeded, copied = succeeded + 1, copied + size
                    progress.line(f"OK      {name} ({size_text(size)})")
            progress.show()
    except KeyboardInterrupt:
        progress.stop.set()
        progress.line("Cancelling...", sys.stderr)
        # AWS's native library prints a traceback for every interrupted part.
        os.dup2(os.open(os.devnull, os.O_WRONLY), 2)
        raise
    finally:
        pool.shutdown(cancel_futures=True)
    progress.line(f"Done: {succeeded} copied ({size_text(copied)}), {failures} failed")
    return failures


TRANSFER = TransferConfig(multipart_threshold=16 * MB, multipart_chunksize=16 * MB, max_concurrency=PART_CONCURRENCY)


# -------------------------------------------------------------------- upload

def ensure_bucket(s3, bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        s3.create_bucket(Bucket=bucket)
        print(f"Created bucket {bucket}")


def upload_job(s3, path, bucket, key):
    def upload(progress):
        kind, encoding = mimetypes.guess_type(path)
        extra = {"ContentType": kind if kind and not encoding else "application/octet-stream"}
        s3.upload_file(path, bucket, key, ExtraArgs=extra, Config=TRANSFER, Callback=progress.add)
    return f"{bucket}/{key}", os.path.getsize(path), upload


def scan_folder(root):
    """Returns (files, empty folders, problems); paths are relative with '/'."""
    files, empty, problems = [], [], []
    for folder, folders, names in os.walk(root, onerror=lambda e: problems.append(f"{e.filename}: {e.strerror}")):
        for name in [n for n in folders if is_link(os.path.join(folder, n))]:
            folders.remove(name)    # could point outside the folder or back to a parent
            print(f"SKIPPED link to folder {os.path.join(folder, name)}", file=sys.stderr)
        relative = os.path.relpath(folder, root).replace(os.sep, "/")
        base = "" if relative == "." else relative + "/"
        files += [(os.path.join(folder, n), base + n) for n in names]
        if not folders and not names:
            empty.append(base)
    return files, empty, problems


def upload(s3, local, remote, workers):
    bucket, key = split_remote(remote)
    path = long_path(local)
    failures = 0
    if os.path.isfile(path):
        if not key or key.endswith("/"):
            key += os.path.basename(path)
        jobs = [upload_job(s3, path, bucket, key)]
    elif os.path.isdir(path):
        prefix = key.rstrip("/") + "/" if key.strip("/") else ""
        files, empty, problems = scan_folder(path)
        jobs = []
        for file, relative in files:
            try:
                jobs.append(upload_job(s3, file, bucket, prefix + relative))
            except OSError as e:    # broken link, or deleted meanwhile
                problems.append(f"{file}: {e.strerror}")
        # S3 has no folders: an object named "folder/" represents an empty one.
        for name in empty:
            if marker := prefix + name:
                jobs.append((f"{bucket}/{marker}", 0,
                             lambda _, k=marker: s3.put_object(Bucket=bucket, Key=k, Body=b"")))
        for problem in problems:
            print(f"FAILED  {problem}", file=sys.stderr)
        failures = len(problems)
    else:
        raise UserError(f"No such file or folder: {local}")
    ensure_bucket(s3, bucket)
    return run(jobs, workers, failures)


# ------------------------------------------------------------------ download

def download_job(s3, bucket, key, size, target):
    def download(progress):
        os.makedirs(os.path.dirname(target), exist_ok=True)
        # boto3 writes to a temporary name and renames it when complete.
        s3.download_file(bucket, key, target, Config=TRANSFER, Callback=progress.add)
    return f"{bucket}/{key}", size, download


def remote_file_size(s3, bucket, key):
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return None
        raise


def download(s3, remote, local, workers):
    bucket, key = split_remote(remote)
    if key and not key.endswith("/"):
        size = remote_file_size(s3, bucket, key)
        if size is not None:
            name = key.rsplit("/", 1)[-1]
            if local is None or local.endswith(("/", os.sep)) or os.path.isdir(local):
                target = local_target(long_path(local or "."), name)
            else:
                target = long_path(local)
            return run([download_job(s3, bucket, key, size, target)], workers)

    prefix = key.rstrip("/") + "/" if key.strip("/") else ""
    objects = [(o["Key"], o["Size"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
               for o in page.get("Contents", [])]
    if not objects and prefix:
        raise UserError(f"No such file or folder on the server: {bucket}/{key}")
    root = long_path(local or prefix.rstrip("/").rsplit("/", 1)[-1] or bucket)
    os.makedirs(root, exist_ok=True)

    jobs, failures, targets = [], 0, {}
    for name, size in objects:
        relative = name[len(prefix):]
        try:
            if name.endswith("/"):  # folder marker
                if relative:
                    os.makedirs(local_target(root, relative[:-1]), exist_ok=True)
                continue
            target = local_target(root, relative)
            other = targets.setdefault(os.path.normcase(target), name)
            if other != name:
                raise ValueError(f"has the same local name as {other}")
        except (ValueError, OSError) as e:
            failures += 1
            print(f"FAILED  {bucket}/{name}: {e}", file=sys.stderr)
            continue
        jobs.append(download_job(s3, bucket, name, size, target))
    return run(jobs, workers, failures)


# --------------------------------------------------------------------- exec

class ExecError(UserError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


def exec_request(settings, operation="", **values):
    request = urllib.request.Request(settings["S3_ENDPOINT"].rstrip("/") + "/_exec" + operation,
                                     json.dumps(values).encode(), {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)
    except urllib.error.HTTPError as e:
        try:
            error = json.load(e)
            code, message = error["error"], error["message"]
        except (ValueError, KeyError, TypeError):
            code, message = "", f"The server answered {e.code} {e.reason}"
        raise ExecError(code, message) from None


def forward_input(settings, session):
    """Send what is typed or piped into this program to the remote one."""
    # Not sys.stdin: a thread blocked in it would crash Python at exit.
    source, typed = open(0, "rb", closefd=False), sys.stdin.isatty()
    while True:
        data = source.readline() if typed else source.read1(256 * 1024)
        if not data:
            values = {"eof": True}
        elif typed:     # send as text, whatever the encoding of this console
            values = {"input": data.decode(sys.stdin.encoding, "replace").replace("\r\n", "\n")}
        else:
            values = {"input_base64": base64.b64encode(data).decode()}
        while True:
            try:
                exec_request(settings, "/input", session=session, **values)
                break
            except ExecError as e:
                if e.code != "InputNotRead":
                    return      # the program has finished
                time.sleep(0.5)
            except OSError as e:
                print(f"Error: input was not sent: {e}", file=sys.stderr)
                return
        if not data:
            return


def execute(settings, folder, command):
    """Returns the exit code of the remote program."""
    if not settings.get("S3_EXEC_TOKEN"):
        raise UserError("Missing setting: S3_EXEC_TOKEN (see .env.example)")
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(newline="")      # print line ends as received
    session = None
    try:
        # Short waits: Ctrl+C has no effect on Windows during a request.
        result = exec_request(settings, token=settings["S3_EXEC_TOKEN"], cwd=folder, command=command, wait=1)
        while True:
            print(result["stdout"], end="", flush=True)
            print(result["stderr"], end="", file=sys.stderr, flush=True)
            if result["status"] == "background":
                print(f"Started in background, process {result['pid']}", file=sys.stderr)
                return 0
            if result["status"] == "finished":
                break
            if session is None:
                session = result["session"]
                if sys.stdin:
                    threading.Thread(target=forward_input, args=(settings, session), daemon=True).start()
            result = exec_request(settings, "/output", session=session, wait=2)
    except KeyboardInterrupt:
        if session:
            exec_request(settings, "/kill", session=session)
        raise
    code = result["exit_code"]
    if code < 0:
        return 128 - code       # ended by a signal, as shells report it
    return code - 2 ** 32 if code >= 2 ** 31 else code


# ---------------------------------------------------------------------- main

def positive(text):
    if (number := int(text)) < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def main():
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(errors="replace")    # file names the console cannot display
    parser = argparse.ArgumentParser(description="Copy files and folders to and from an S3 server, and execute commands there.")
    parser.add_argument("--env", default=Path(__file__).with_name(".env"), help="settings file (default: .env next to client.py)")
    parser.add_argument("--workers", type=positive, default=4, help="files copied at the same time (default: 4)")
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("upload", help="copy a local file or folder to the server")
    up.add_argument("local", help="file or folder")
    up.add_argument("remote", help="BUCKET[/PATH]")
    down = commands.add_parser("download", help="copy a file or folder from the server")
    down.add_argument("remote", help="BUCKET[/PATH]; end with / to force a folder")
    down.add_argument("local", nargs="?", help="destination (default: same name in the current folder)")
    ex = commands.add_parser("exec", help="execute a command on the server")
    ex.add_argument("folder", help="folder on the server in which to execute; relative to its S3_ROOT")
    ex.add_argument("command_line", metavar="command", help="command line, in quotes; end with & to run in background")
    args = parser.parse_args()
    try:
        settings = load_settings(args.env)
        if args.command == "exec":
            return execute(settings, args.folder, args.command_line)
        s3 = connect(settings, args.workers)
        if args.command == "upload":
            failures = upload(s3, args.local, args.remote, args.workers)
        else:
            failures = download(s3, args.remote, args.local, args.workers)
    except KeyboardInterrupt:
        return 130
    except (UserError, Boto3Error, BotoCoreError, ClientError, OSError, ValueError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
