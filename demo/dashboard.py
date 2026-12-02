#!/usr/bin/env python3
# python3 demo/dashboard.py, then open http://localhost:8000.
# each run saves the final ledger to demo/results/run-<time>.json.
import json, os, socket, subprocess, tempfile, time
from http.server import BaseHTTPRequestHandler, HTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
IDS = ["coord", "S", "F1", "F2", "L"]
MS = 1_000_000  # durations are in nanoseconds
BIN = os.path.join(tempfile.mkdtemp(), "p3")
subprocess.run(["go", "build", "-o", BIN, "./cmd/p3"], cwd=os.path.join(HERE, "../src"), check=True)

procs = {}
run = {}  # dir, cfg, result


def start(id):
    log = open(os.path.join(run["dir"], id + ".log"), "a")
    procs[id] = subprocess.Popen([BIN, "-id", id, "-config", run["cfg"]], stdout=log, stderr=log)


def new_run():
    for p in procs.values():
        p.kill()
    d = tempfile.mkdtemp()
    ports = []
    for _ in IDS:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        s.close()
    cfg = {
        "Dir": d,
        "Addrs": {id: f"127.0.0.1:{p}" for id, p in zip(IDS, ports)},
        "Params": {"Seed": 1, "NumTxns": 8_000_000, "Accounts": 40, "Window": 20, "Threshold": 2},
        "SnapshotInterval": 1000 * MS, "SnapshotTimeout": 3000 * MS,
        "HeartbeatInterval": 100 * MS, "HeartbeatTimeout": 500 * MS,
    }
    run.update(dir=d, cfg=os.path.join(d, "cluster.json"), result=None)
    with open(run["cfg"], "w") as f:
        json.dump(cfg, f)
    for id in IDS:
        start(id)


def status():
    def read(path):
        try:
            with open(os.path.join(run["dir"], path)) as f:
                return f.read()
        except OSError:
            return ""

    ledger = read("L/ledger.json")
    if ledger and not run["result"]:  # first time it's done: save a readable copy
        os.makedirs(os.path.join(HERE, "results"), exist_ok=True)
        run["result"] = f"demo/results/run-{time.strftime('%H%M%S')}.json"
        with open(os.path.join(HERE, "..", run["result"]), "w") as f:
            json.dump(json.loads(ledger), f, indent=2)
    return {
        "procs": {id: "running" if p.poll() is None else "killed" for id, p in procs.items()},
        "state": read("coord/state.json"),
        "log": read("coord.log").splitlines()[-15:],
        "result": run["result"],
    }


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/status":
            body, kind = json.dumps(status()).encode(), "application/json"
        else:
            body, kind = open(os.path.join(HERE, "index.html"), "rb").read(), "text/html"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # /new, /kill/<id> or /run/<id>
        _, op, *id = self.path.split("/")
        if op == "new":
            new_run()
        elif op == "kill":
            procs[id[0]].kill()
        elif op == "run" and procs[id[0]].poll() is not None:
            start(id[0])
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


new_run()
print("open http://localhost:8000")
try:
    HTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
finally:
    for p in procs.values():
        p.kill()
