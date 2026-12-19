"""Black-box tests against a temporary kernel. Python 3.9+ standard library."""
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack

ROOT = Path(__file__).resolve().parents[1]
BINARY = "umem-fuzzy-sidecar"
KERNEL = Path(os.environ["KERNEL_BIN"]).resolve()
APP = Path(os.environ.get("APP_BIN", ROOT / "target" / "release" / BINARY)).resolve()
TENANT = "test_" + os.urandom(6).hex()
TOKEN = os.urandom(32).hex()
STAMP = "2026-01-01T10:00:00Z"
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
checks = 0


def check(value, label):
    global checks
    if not value:
        raise AssertionError(label)
    checks += 1
    print(f"PASS {checks} {label}", flush=True)


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def request(host, path, data=None, tenant=None, expected=200):
    headers = {"Content-Type": "application/json"}
    if tenant:
        headers.update({"X-Tenant-ID": tenant, "X-UMEM-Internal-Token": TOKEN})
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request("http://" + host + path, body, headers)
    try:
        response = OPENER.open(req, timeout=15)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        if response.status != expected:
            raise RuntimeError(f"{path} expected {expected}, received {response.status}")
        return json.load(response)


def wait_for(process, predicate):
    for _ in range(120):
        if process.poll() is not None:
            raise RuntimeError(f"Child exited with code {process.returncode}")
        try:
            if predicate() and process.poll() is None:
                return
        except (urllib.error.URLError, ConnectionError):
            pass
        time.sleep(0.1)
    raise TimeoutError("Test fixture did not become ready")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def message(identity, text, **options):
    return dict(sessionId="test", timestamp=STAMP, type="user", sourceId=identity,
                content=text, idempotencyKey="key-" + identity, **options)


def verify():
    receipt = kernel("/verify")
    check(receipt["verified"] is True and receipt.get("verifyScope") == "full"
          and receipt["hashMismatches"] == 0, "Full kernel verification")


with ExitStack() as stack:
    root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR") if k in os.environ}
    env.update(HOME=str(root), USERPROFILE=str(root), TMPDIR=str(root), TMP=str(root), TEMP=str(root))

    def launch(binary, **options):
        proc = subprocess.Popen([binary], cwd=root, env={**env, **options},
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        stack.callback(stop, proc)
        return proc

    host = address()
    engine = launch(KERNEL, UMEM_BASE_DIR=str(root / "store"), UMEM_HOST="127.0.0.1",
                    UMEM_PORT=host.split(":")[1])

    def kernel(path, data=None, tenant=TENANT):
        return request(host, path, data, tenant)

    wait_for(engine, lambda: kernel("/health").get("status") == "ok")
    kernel("/init", {})
    kernel("/session/start", {"sessionId": "test"})
    listener = address()
    config = dict(SIDECAR_TENANT=TENANT, SIDECAR_KERNEL_TOKEN=TOKEN,
                  SIDECAR_KERNEL_URL="http://" + host, SIDECAR_LISTEN=listener)

    def call(path, body=None, expected=200):
        return request(listener, path, body, expected=expected)

    word = "levenshtein"
    for i, text in enumerate(["levenshtein memory", "levnshtein alternative", "independent vocabulary"]):
        kernel("/message", message(str(i), text))
    sidecar = launch(APP, **config, SIDECAR_SYNC_MS="250")
    wait_for(sidecar, lambda: call("/health")["docs"] == 3)
    h = call("/health")
    check(h["tenant"] == TENANT and h["version"] == "0.3.0", "Tenant, version and three initial notes")

    def query(q, k=1):
        return call(f"/fuzzy?q={q}&k={k}")

    variants = [word[:i] + "q" + word[i+1:] for i in range(len(word))]
    variants += [word[:i] + word[i+1:] for i in range(len(word))]
    variants += [word[:i] + "q" + word[i:] for i in range(len(word)+1)]
    check(len(variants) == 34 and all(any(r["sourceId"] == "0" for r in query(v)["results"])
                                      for v in variants), "34 substitutions, insertions and deletions")
    check(any(r["sourceId"] == "0" and r["totalDistance"] == 2
              for r in query("levenshtien", 2)["results"]), "Transposition costs two edits")
    check(query("xyzzyqq", 2)["total_matched_docs"] == 0, "Negative control")
    kernel("/message", message("sync", "quartz"))
    wait_for(sidecar, lambda: call("/health")["docs"] == 4)
    check(query("quartz", 0)["results"][0]["sourceId"] == "sync", "Live update")
    samples = []
    for _ in range(30):
        result = query("levnshtein")
        del result["took_ms"]
        samples.append(json.dumps(result, sort_keys=True))
    check(len(set(samples)) == 1, "30 identical normalized results")
    ranked = query(word)["results"]
    check([r["totalDistance"] for r in ranked] == [0, 1] and ranked[0]["sourceId"] == "0",
          "Exact result beats near match")
    other = TENANT + "_other"
    kernel("/init", {}, other)
    kernel("/session/start", {"sessionId": "test"}, other)
    kernel("/message", message("foreign", "foreignword"), other)
    kernel("/message", message("local", "localword"))
    wait_for(sidecar, lambda: len(query("localword", 0)["results"]) == 1)
    check(kernel("/stats", tenant=other)["totalMessages"] == 1 and call("/health")["docs"] == 5
          and not query("foreignword", 0)["results"], "Second tenant excluded after rebuild")
    verify()
