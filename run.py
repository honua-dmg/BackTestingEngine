#!/usr/bin/env python3
"""Start the live delta pipeline fresh. Run once each morning: the cleaner's
volume baseline never resets in-process.

    python run.py        (macOS, Linux, Windows; Python 3.11+ for a first run)

1. Pulls origin/main when on main.
2. Creates .venv if missing and installs requirements.txt whenever it changed.
3. Starts a local Redis in Docker if none answers (Docker is a prerequisite).
4. Runs app/live/delta_main.py, teeing output to ~/delta-YYYY-MM-DD.log.
"""
import datetime
import hashlib
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VENV = ROOT / ".venv"
PYTHON = VENV / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
REQS = ROOT / "requirements.txt"
REQS_STAMP = VENV / "requirements.sha256"
LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1")


def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)


def ensure_venv(out) -> None:
    if not PYTHON.exists():
        if sys.version_info < (3, 11):
            sys.exit(f"[run] no .venv, and this Python ({sys.version.split()[0]}) is too old to "
                     f"create one (numpy 2.3 needs 3.11+). Run run.py with a newer python.")
        out(f"[run] no .venv: creating it with Python {sys.version.split()[0]}\n")
        if subprocess.run([sys.executable, "-m", "venv", str(VENV)]).returncode:
            sys.exit("[run] creating .venv failed")
    # Re-sync after a pull changed the pins, not on every start.
    digest = hashlib.sha256(REQS.read_bytes()).hexdigest()
    if not REQS_STAMP.exists() or REQS_STAMP.read_text().strip() != digest:
        out("[run] requirements.txt changed: installing into .venv\n")
        if subprocess.run([str(PYTHON), "-m", "pip", "install", "-r", str(REQS)]).returncode:
            sys.exit("[run] pip install failed; fix the error above and re-run")
        REQS_STAMP.write_text(digest)


def redis_target() -> tuple[str, int]:
    """Host/port exactly as delta_main will see them (env + .env via config)."""
    probe = ("import config; k = config.r_live.connection_pool.connection_kwargs; "
             "print(k['host'], k['port'])")
    res = subprocess.run([str(PYTHON), "-c", probe], cwd=ROOT / "app",
                         capture_output=True, text=True)
    if res.returncode:
        sys.exit(f"[run] couldn't read the Redis config:\n{res.stderr.strip()}")
    host, port = res.stdout.split()
    return host, int(port)


def redis_up(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1) as s:
            s.sendall(b"PING\r\n")
            # +PONG, or -NOAUTH if it wants a password: either way a server is there.
            return s.recv(64)[:1] in (b"+", b"-")
    except OSError:
        return False


def ensure_redis(out) -> None:
    host, port = redis_target()
    if redis_up(host, port):
        return
    if host not in LOCAL_HOSTS:
        sys.exit(f"[run] Redis at {host}:{port} isn't answering. It's not local, so run.py won't "
                 f"start it; set REDIS_HOST=localhost in .env to use a local one.")

    # Docker is a prerequisite: same Redis on macOS, Linux and Windows.
    if not shutil.which("docker"):
        sys.exit("[run] no Redis running and docker isn't on PATH: install Docker Desktop.")
    out(f"[run] starting Redis in Docker (container delta-redis) on port {port}\n")
    if subprocess.run(["docker", "start", "delta-redis"], capture_output=True).returncode:
        run = subprocess.run(["docker", "run", "-d", "--name", "delta-redis",
                              "-p", f"127.0.0.1:{port}:6379", "redis:alpine"],
                             capture_output=True, text=True)
        if run.returncode:
            sys.exit(f"[run] docker couldn't start Redis (is Docker Desktop running?):\n"
                     f"{run.stderr.strip()}")

    for _ in range(20):
        if redis_up(host, port):
            return
        time.sleep(0.5)
    sys.exit(f"[run] started Redis but it isn't answering on {host}:{port}")


def main() -> int:
    log_path = Path.home() / f"delta-{datetime.date.today().isoformat()}.log"

    with open(log_path, "a", encoding="utf-8") as log:
        def out(line: str) -> None:
            sys.stdout.write(line)
            sys.stdout.flush()
            log.write(line)
            log.flush()

        # Only fast-forward main; on any other branch run it as-is rather than
        # switching away from work in progress. A failed pull must not stop the run.
        branch = git("rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
        if branch == "main":
            pull = git("pull", "--ff-only", "origin", "main")
            if pull.returncode:
                out(f"[run] git pull failed, running current checkout:\n{pull.stderr.strip()}\n")
        else:
            out(f"[run] on {branch}, not main: skipping pull\n")
        head = git("rev-parse", "--short", "HEAD").stdout.strip()

        ensure_venv(out)   # after the pull: it may have changed requirements.txt
        ensure_redis(out)

        out(f"[run] {datetime.datetime.now():%Y-%m-%d %H:%M:%S} starting delta_main "
            f"at {head}, logging to {log_path}\n")
        child = subprocess.Popen(
            [str(PYTHON), "-u", "-m", "live.delta_main"],
            cwd=ROOT / "app",
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            # Windows pipes default to the ANSI codepage; the app prints emoji.
            env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        )
        assert child.stdout is not None  # stdout=PIPE
        # Ctrl-C reaches delta_main too (same console). Keep reading so its
        # shutdown lines still land in the log; stop when it closes its output.
        while True:
            try:
                for line in child.stdout:
                    out(line)
                break
            except KeyboardInterrupt:
                continue
        return child.wait()


if __name__ == "__main__":
    sys.exit(main())
