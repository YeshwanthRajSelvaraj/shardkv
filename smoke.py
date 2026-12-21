"""Exercise four native processes on loopback after go build -o shardkv ./cmd/server."""
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

binary = Path("shardkv.exe" if os.name == "nt" else "shardkv").resolve()
processes = []
addresses = [f"127.0.0.1:{port}" for port in range(19321, 19324)]


def start(*args):
    child = subprocess.Popen([binary, *args])
    processes.append(child)
    return child


def request(value=None):
    req = Request("http://127.0.0.1:19320/kv/cart", data=value,
                  method="GET" if value is None else "PUT")
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def wait_for(predicate):
    for _ in range(60):
        try:
            if predicate():
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise TimeoutError("cluster did not converge")


try:
    a, b, c = [start("-listen", address) for address in addresses]
    gateway = start("-listen", "127.0.0.1:19320", "-peers", ",".join(addresses))
    wait_for(lambda: request(b"first")["Replies"] == 3)
    assert all(p.poll() is None for p in processes)
    a.terminate()
    a.wait()
    assert request(b"second")["Replies"] == 2
    start("-listen", addresses[0])
    wait_for(lambda: request()["Repaired"] == 1)
    result = request()
    assert result["Value"] == "second" and result["Replies"] == 3
    for p in (b, c):
        p.terminate()
        p.wait()
    try:
        request()
        raise AssertionError("expected quorum failure")
    except HTTPError as error:
        assert error.code == 503
    print("PASS: replication, outage, restart, read repair and quorum failure")
finally:
    for p in processes:
        if p.poll() is None:
            p.terminate()
        p.wait()
