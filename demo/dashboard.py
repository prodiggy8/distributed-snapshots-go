#!/usr/bin/env python3
# python3 demo/dashboard.py [transactions], then open http://localhost:8000.
# runs the cluster as separate processes and lets you kill, pause and restart
# them from the browser; state comes from the coordinator's log and state.json.
import json, os, signal, socket, subprocess, sys, tempfile, threading, time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "src")
NODES = ["S", "F1", "F2", "L"]
ALL = NODES + ["coord"]
MS = 1_000_000  # time.Duration is in nanoseconds
TXNS = int(sys.argv[1]) if len(sys.argv) > 1 else 20_000_000  # about a minute

BIN = os.path.join(tempfile.mkdtemp(prefix="p3-demo-"), "p3")
subprocess.run(["go", "build", "-o", BIN, "./cmd/p3"], cwd=SRC, check=True)

lock = threading.Lock()
procs, paused = {}, set()
run = {}  # dir, config path, start time, expected ledger


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]  # held together so none repeats
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def start_proc(id):
    log = open(os.path.join(run["dir"], id + ".log"), "a")
    procs[id] = subprocess.Popen([BIN, "-id", id, "-config", run["cfg"]], stdout=log, stderr=log)
    paused.discard(id)


def stop_all():
    for p in procs.values():
        p.kill()
        p.wait()
    procs.clear()


def start_cluster():
    stop_all()
    d = tempfile.mkdtemp(prefix="p3-run-")
    cfg = {
        "Dir": d,
        "Addrs": {id: f"127.0.0.1:{p}" for id, p in zip(ALL, free_ports(len(ALL)))},
        "Params": {"Seed": 1, "NumTxns": TXNS, "Accounts": 40, "Window": 20, "Threshold": 2},
        "SnapshotInterval": 1000 * MS,
        "SnapshotTimeout": 3000 * MS,
        "HeartbeatInterval": 100 * MS,
        "HeartbeatTimeout": 500 * MS,
    }
    path = os.path.join(d, "cluster.json")
    with open(path, "w") as f:
        json.dump(cfg, f)
    out = subprocess.run([BIN, "-expected", "-config", path], capture_output=True, check=True).stdout
    run.update(dir=d, cfg=path, start=time.time(), expected=json.loads(out))
    for id in ALL:
        start_proc(id)


def act(op, id):
    p = procs[id]
    if op == "kill" and p.poll() is None:
        p.kill()  # a crash: works on paused processes too
        p.wait()
    elif op == "run" and p.poll() is not None:
        start_proc(id)
    elif op == "pause" and p.poll() is None:
        p.send_signal(signal.SIGSTOP)
        paused.add(id)
    elif op == "resume" and id in paused:
        p.send_signal(signal.SIGCONT)
        paused.discard(id)


def read(path, default):
    try:
        with open(os.path.join(run["dir"], path)) as f:
            return json.load(f) if path.endswith(".json") else f.read()
    except (OSError, ValueError):
        return default


def state():
    events, seen = [], {id: "up" for id in NODES}
    for line in read("coord.log", "").splitlines():
        try:
            at = datetime.strptime(line[:26], "%Y/%m/%d %H:%M:%S.%f").timestamp()
        except ValueError:
            continue
        text = line[27:]
        events.append({"at": round(at - run["start"], 2), "text": text})
        word, _, id = text.partition(" ")
        if word in ("crash", "recovered") and id in seen:
            seen[id] = "crashed" if word == "crash" else "up"
    st = read("coord/state.json", {})
    ledger = read("L/ledger.json", None)
    procs_state = {}
    for id, p in procs.items():
        procs_state[id] = "killed" if p.poll() is not None else "paused" if id in paused else "running"
    return {
        "epoch": st.get("Epoch", 0),
        "snapshot": st.get("LatestComplete", 0),
        "procs": procs_state,
        "seen": seen,
        "events": events[-14:],
        "txns": TXNS,
        "done": ledger is not None,
        "match": ledger == run["expected"],
    }


class Handler(BaseHTTPRequestHandler):
    def reply(self, body, kind):
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/state":
            with lock:
                self.reply(json.dumps(state()).encode(), "application/json")
        else:
            with open(os.path.join(HERE, "index.html"), "rb") as f:
                self.reply(f.read(), "text/html")

    def do_POST(self):
        q = parse_qs(urlparse(self.path).query)
        with lock:
            if self.path.startswith("/reset"):
                start_cluster()
            else:
                act(q["op"][0], q["id"][0])
        self.reply(b"ok", "text/plain")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())  # so the finally below runs
    start_cluster()
    print("open http://localhost:8000")
    try:
        ThreadingHTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_all()
