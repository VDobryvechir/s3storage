"""Runs shell commands and keeps track of those that did not finish within one request."""
import ctypes
import glob
import logging
import os
import platform
import secrets
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

WINDOWS = os.name == "nt"
if WINDOWS:
    import msvcrt
    from ctypes import wintypes

log = logging.getLogger("s3server")

MAX_WAIT = 10                   # seconds a request waits for a program
INPUT_IDLE = 0.5                # seconds a program must be blocked on its input to count as waiting for it
MAX_UNREAD = 4 * 1024 * 1024    # per stream; then the program is paused until its output is requested
KEEP_FINISHED = 3600            # seconds a finished program is remembered after the last request
FALLBACK_ENCODING = "mbcs" if WINDOWS else "utf-8"     # of programs that do not write UTF-8

# Starts cmd in a console that uses UTF-8. Otherwise it replaces characters outside the old code page by "?".
LAUNCHER = """
import ctypes, subprocess, sys
kernel = ctypes.windll.kernel32
kernel.SetConsoleCP(65001)
kernel.SetConsoleOutputCP(65001)
kernel.ExitProcess(ctypes.c_uint(subprocess.call(sys.argv[1], shell=True)))
"""


class CommandError(Exception):
    def __init__(self, status, code, message):
        self.status, self.code, self.message = status, code, message
        super().__init__(message)


# ------------------------------------------- is a program waiting for input?

class PipeInfo(ctypes.Structure):   # FILE_PIPE_LOCAL_INFORMATION
    _fields_ = [(name, ctypes.c_uint32) for name in (
        "type", "configuration", "max_instances", "instances", "inbound_quota", "read_available",
        "outbound_quota", "write_available", "state", "end")]


def blocked_on_input_windows(pipe):
    """A pending read on an empty pipe reduces the space available for writing."""
    info, status = PipeInfo(), (ctypes.c_void_p * 2)()
    result = ctypes.windll.ntdll.NtQueryInformationFile(
        wintypes.HANDLE(msvcrt.get_osfhandle(pipe.fileno())), status, ctypes.byref(info), ctypes.sizeof(info), 24)
    return result == 0 and info.write_available < info.inbound_quota


def blocked_on_input_linux(pipe):
    """Is some process inside the system call read() on this pipe?"""
    read = {"x86_64": "0", "aarch64": "63", "riscv64": "63"}.get(platform.machine(), "3")
    name = f"pipe:[{os.fstat(pipe.fileno()).st_ino}]"
    for path in glob.iglob("/proc/[0-9]*/task/[0-9]*/syscall"):
        try:
            with open(path) as f:
                call = f.read().split()
            if len(call) > 2 and call[0] == read and os.readlink(f"{path[:-8]}/fd/{int(call[1], 16)}") == name:
                return True
        except (OSError, ValueError):
            continue    # ended meanwhile, or belongs to another user
    return False


blocked_on_input = blocked_on_input_windows if WINDOWS else blocked_on_input_linux


# ------------------------------------------------------------------- programs

def decode(data, final):
    """(text, number of bytes used). Programs write UTF-8 or the default encoding of the system."""
    try:
        return data.decode("utf-8"), len(data)
    except UnicodeDecodeError as e:
        if not final and e.reason == "unexpected end of data":
            return data[:e.start].decode("utf-8"), e.start     # the rest of the character follows
        return data.decode(FALLBACK_ENCODING, "replace"), len(data)


def start(command, folder, **streams):
    options = ({"creationflags": subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP} if WINDOWS
               else {"start_new_session": True})
    if WINDOWS:
        command = [sys.executable, "-I", "-S", "-c", LAUNCHER, command]
    try:
        return subprocess.Popen(command, cwd=folder, shell=not WINDOWS, bufsize=0, **options, **streams)
    except (OSError, ValueError) as e:
        raise CommandError(400, "CannotStart", f"The command cannot be started: {e}") from None


class Program:
    def __init__(self, command, folder):
        self.token = secrets.token_urlsafe(32)
        self.used = self.last_read = time.monotonic()
        self.changed = threading.Condition()
        self.output = {"stdout": bytearray(), "stderr": bytearray()}
        self.exit_code = None
        self.input = None               # bytes that the program has not read yet
        self.eof = False
        self.input_reported = False     # the caller already knows that input is needed
        self.process = start(command, folder, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        readers = [threading.Thread(target=self._read, args=(name,), daemon=True) for name in self.output]
        for thread in readers:
            thread.start()
        threading.Thread(target=self._write, daemon=True).start()
        threading.Thread(target=self._watch, args=(readers,), daemon=True).start()

    # Threads

    def _read(self, name):
        pipe, buffer = getattr(self.process, name), self.output[name]
        with pipe:
            while data := pipe.read(65536):
                with self.changed:
                    buffer += data
                    self.changed.notify_all()
                    self.changed.wait_for(lambda: len(buffer) < MAX_UNREAD)
                    self.last_read = time.monotonic()

    def _write(self):
        pipe = self.process.stdin
        while True:
            with self.changed:
                self.changed.wait_for(lambda: self.input is not None or self.eof or self.exit_code is not None)
                data = self.input
                if data is None:
                    self.eof = True
                    pipe.close()
                    return
            try:
                view = memoryview(data)
                while view:
                    view = view[pipe.write(view):]
                if WINDOWS:
                    os.fsync(pipe.fileno())     # returns when the program has read everything
            except OSError:
                pass    # the program ended or closed its input
            with self.changed:
                self.input = None
                self.changed.notify_all()

    def _watch(self, readers):
        code = self.process.wait()
        # Programs it left running may keep the output open: do not wait for those once they are silent.
        ended = time.monotonic()
        for thread in readers:
            while thread.is_alive() and (time.monotonic() < max(ended, self.last_read) + 1 or self._full()):
                thread.join(0.1)
        with self.changed:
            self.exit_code = code
            self.changed.notify_all()

    # Requests

    def _full(self):
        return any(len(b) >= MAX_UNREAD for b in self.output.values())

    def _needs_input(self):
        return self.input is None and not self.eof and blocked_on_input(self.process.stdin)

    def wait(self, seconds, for_output):
        """Wait until the program ends, needs input or, optionally, has written something."""
        deadline, blocked_since = time.monotonic() + seconds, None
        with self.changed:
            self.used = time.monotonic()
            while True:
                now = time.monotonic()
                needs_input = self.exit_code is None and self._needs_input()
                if not needs_input:
                    blocked_since, self.input_reported = None, False
                elif blocked_since is None:
                    blocked_since = now
                if (self.exit_code is not None or now >= deadline or self._full()
                        or for_output and any(self.output.values())
                        or needs_input and not self.input_reported and now - blocked_since >= INPUT_IDLE):
                    return self._result(needs_input)
                self.changed.wait(min(0.1, deadline - now))

    def _result(self, needs_input):
        ended, result = self.exit_code is not None, {}
        for name, buffer in self.output.items():
            result[name], used = decode(bytes(buffer), ended or needs_input)
            del buffer[:used]
        self.changed.notify_all()
        self.input_reported = needs_input
        self.used = time.monotonic()
        status = "finished" if ended else "waiting_input" if needs_input else "running"
        return {"status": status, "exit_code": self.exit_code, **result, "session": None if ended else self.token}

    def send(self, data, eof):
        with self.changed:
            self.used = time.monotonic()
            if not self.changed.wait_for(lambda: self.input is None or self.exit_code is not None, MAX_WAIT):
                raise CommandError(409, "InputNotRead", "The program has not read the previous input yet. Try again.")
            if self.exit_code is not None:
                raise CommandError(409, "Finished", "The program has finished")
            if self.eof:
                raise CommandError(409, "InputClosed", "The input of the program was already closed")
            self.input, self.eof, self.input_reported = data or None, eof, False
            self.changed.notify_all()

    def kill(self):
        """End the program and everything it started."""
        if self.process.poll() is not None:
            return
        if WINDOWS:
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(self.process.pid)], capture_output=True,
                           stdin=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


class Commands:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.programs, self.lock = {}, threading.Lock()

    def execute(self, folder, command, seconds):
        folder = self.root / folder
        try:
            exists = folder.is_dir()
        except (OSError, ValueError):
            exists = False
        if not exists:
            raise CommandError(400, "NoSuchFolder", f"No such folder: {folder}")
        command = command.strip()
        background = command.endswith("&") and not command.endswith("&&")
        if background:
            command = command[:-1].rstrip()
        if not command:
            raise CommandError(400, "InvalidRequest", "The command is empty")
        if background:
            null = subprocess.DEVNULL
            process = start(command, folder, stdin=null, stdout=null, stderr=null)
            threading.Thread(target=process.wait, daemon=True).start()     # leaves no zombie process
            log.info("Started background process %s", process.pid)
            return {"status": "background", "exit_code": None, "stdout": "", "stderr": "", "session": None,
                    "pid": process.pid}

        program = Program(command, folder)
        log.info("Started process %s", program.process.pid)
        with self.lock:
            now = time.monotonic()
            for token, other in list(self.programs.items()):
                if other.exit_code is not None and now - other.used > KEEP_FINISHED:
                    del self.programs[token]
            self.programs[program.token] = program
        result = program.wait(seconds, for_output=False)
        if result["session"] is None:
            with self.lock:
                self.programs.pop(program.token, None)
        return result

    def find(self, token):
        with self.lock:
            program = self.programs.get(token)
        if program is None:
            raise CommandError(404, "NoSuchSession", "The session does not exist or has expired")
        return program

    def close(self):
        """End the programs that nobody can reach any more; background ones keep running."""
        with self.lock:
            programs = list(self.programs.values())
            self.programs.clear()
        for program in programs:
            program.kill()
