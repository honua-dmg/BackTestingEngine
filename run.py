#!/usr/bin/env python3
"""Start the live delta pipeline fresh. Run once each morning: the cleaner's
volume baseline never resets in-process.

    python run.py        (macOS, Linux, Windows; any Python 3 works)

Pulls origin/main first when on main, then runs app/live/delta_main.py with the
repo's .venv, teeing output to ~/delta-YYYY-MM-DD.log (appended).
"""
import datetime
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)


def main() -> int:
    python = ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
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

        out(f"[run] {datetime.datetime.now():%Y-%m-%d %H:%M:%S} starting delta_main "
            f"at {head}, logging to {log_path}\n")
        child = subprocess.Popen(
            [str(python), "-u", "-m", "live.delta_main"],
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
