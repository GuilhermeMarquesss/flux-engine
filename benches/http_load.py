"""Linux HTTP measurements. Put release binaries on PATH and use an idle port 3000."""
import concurrent.futures
import contextlib
import http.client
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
import urllib.request


@contextlib.contextmanager
def running(root):
    with subprocess.Popen(["flux-server"], env=dict(os.environ, FLUX_CONTAINER="0",
                          FLUX_DATA_DIR=str(root), FLUX_TOPICS="orders"),
                          stdout=subprocess.DEVNULL) as server:
        try:
            for _ in range(200):
                if server.poll() is not None:
                    raise RuntimeError("server exited")
                try:
                    with urllib.request.urlopen("http://127.0.0.1:3000/healthz", timeout=1):
                        break
                except OSError:
                    time.sleep(.025)
            else:
                raise RuntimeError("startup timeout")
            yield server
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=15)


def produce(size, worker, count):
    samples = []
    conn = http.client.HTTPConnection("127.0.0.1", 3000, timeout=15)
    try:
        for i in range(count):
            data = json.dumps(dict(key=f"{worker}-{i}", schema_version=1, payload="x"*size))
            start = time.perf_counter()
            conn.request("POST", "/v1/topics/orders/events", data, {"Content-Type":"application/json"})
            response = conn.getresponse()
            response.read()
            if response.status != 201:
                raise RuntimeError(response.status)
            samples.append((time.perf_counter()-start)*1000)
    finally:
        conn.close()
    return samples


def measure(root, size, producers, count=200):
    def usage():
        return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())

    with running(root) as server:
        before = usage()
        with concurrent.futures.ThreadPoolExecutor(producers) as pool:
            start = time.perf_counter()
            jobs = [pool.submit(produce, size, w, count//producers) for w in range(producers)]
            samples = sorted(ms for job in jobs for ms in job.result())
            elapsed = time.perf_counter()-start
        with contextlib.closing(sqlite3.connect(root/"consumer.sqlite3")) as db:
            deadline = time.monotonic()+30
            while db.execute("SELECT sum(next_offset) FROM checkpoints").fetchone()[0] != count:
                if time.monotonic()>deadline:
                    raise TimeoutError("consumer lag")
                time.sleep(.02)
        peak = next(line.split()[1] for line in Path(f"/proc/{server.pid}/status").read_text().splitlines()
                    if line.startswith("VmHWM:"))
        print(size, producers, round(count/elapsed, 1), round(samples[count//2-1], 3),
              round(samples[count*95//100-1], 3), usage()-before, peak, flush=True)


if __name__ == "__main__":
    print("bytes producers events/s p50_ms p95_ms growth_bytes peak_RSS_KiB")
    for size in (128, 4096):
        for producers in (1, 4):
            with tempfile.TemporaryDirectory() as root:
                measure(Path(root), size, producers)
