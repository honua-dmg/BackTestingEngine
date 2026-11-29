import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import subprocess

import pytest

from live import delta_main


class FakeRedis(dict):
    def get(self, k): return dict.get(self, k)
    def set(self, k, v): self[k] = str(v)
    def delete(self, k): self.pop(k, None)


def test_second_instance_refuses_while_holder_alive():
    holder = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        r = FakeRedis({delta_main.LOCK: str(holder.pid)})
        with pytest.raises(SystemExit, match=str(holder.pid)):
            delta_main._acquire_live_lock(r)
    finally:
        holder.kill()
        holder.wait()


def test_dead_holder_does_not_block_start():
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    r = FakeRedis({delta_main.LOCK: str(dead.pid)})
    delta_main._acquire_live_lock(r)  # no exit


def test_release_only_deletes_own_lock():
    r = FakeRedis({delta_main.LOCK: "1"})  # someone else's
    delta_main._release_live_lock(r)
    assert r.get(delta_main.LOCK) == "1"
    r.set(delta_main.LOCK, os.getpid())
    delta_main._release_live_lock(r)
    assert r.get(delta_main.LOCK) is None
