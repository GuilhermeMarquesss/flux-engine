"""Run against isolated release binaries on PATH. Requires a free local port 3000."""
from pathlib import Path
import contextlib
import json
import sqlite3
import subprocess
import sys
import time
import threading
import tempfile
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benches"))
from http_load import running


def cli(*args):
    return subprocess.check_output(["flux", *args], text=True, timeout=10)


def verify(root):
    with running(root) as server:
        with contextlib.closing(sqlite3.connect(root/"consumer.sqlite3")) as db:
            db.execute("BEGIN IMMEDIATE")
            # Hold the sink while filling exactly one partition.
            data = json.dumps(dict(key="123456789", schema_version=1, payload="demo")).encode()
            request = urllib.request.Request("http://127.0.0.1:3000/v1/topics/orders/events",
                                             data, {"Content-Type":"application/json"})
            for offset in range(256):
                with urllib.request.urlopen(request, timeout=10) as response:
                    assert json.load(response) == {"partition":2,"offset":offset}
            try:
                urllib.request.urlopen(request, timeout=10)
            except urllib.error.HTTPError as error:
                assert error.code == 429
            else:
                raise AssertionError("expected overload")
            assert "flux_overload_total 1" in cli("inspect")
            server.kill()
            server.wait(timeout=10)
    path = next(root.glob("**/p2/*.log"))
    original = path.read_bytes()
    with path.open("ab") as tail:
        tail.write(b"\x10\x00")
    with running(root):
        rows = [json.loads(line) for line in cli("replay","orders","2","98").splitlines()]
        assert [r["offset"] for r in rows] == list(range(98,256))
        assert path.read_bytes() == original
        with subprocess.Popen(["flux","consume","orders","2","255"], stdout=subprocess.PIPE) as follower:
            try:
                timer = threading.Timer(10, follower.kill)
                timer.start()
                assert json.loads(follower.stdout.readline())["offset"] == 255
            finally:
                timer.cancel()
                follower.terminate()
        uid = "11111111-2222-4333-8444-555555555555"
        with contextlib.closing(sqlite3.connect(root/"consumer.sqlite3")) as db:
            def wait_for(n):
                end = time.monotonic()+60
                while db.execute("SELECT max(next_offset) FROM checkpoints").fetchone()[0] != n:
                    if time.monotonic() > end:
                        raise TimeoutError("checkpoint")
                    time.sleep(.05)
            wait_for(256)
            for i in (256, 257):
                assert json.loads(cli("publish","orders","123456789","duplicate",uid))["offset"] == i
            wait_for(258)
            assert db.execute("SELECT count(*) FROM sink WHERE event_id=?", (uid,)).fetchone()[0] == 1
    corrupt = bytearray(path.read_bytes())
    corrupt[8] ^= 1
    path.write_bytes(corrupt)
    try:
        with running(root):
            raise AssertionError("corruption accepted")
    except RuntimeError as exc:
        assert str(exc) == "server exited"
    assert path.read_bytes() == corrupt
    print("PASS: lag 429, SIGKILL, tail repair, replay, follow, deduplication, corruption refusal")


with tempfile.TemporaryDirectory() as directory:
    verify(Path(directory))
