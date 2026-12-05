# Snapshot and Rollback

A Go library that lets a group of nodes recover from crashes.

Team: Allen Liu (allenl2) and Gustavo Grancieiro Ramalho (gramalho)

## What it does

- **Snapshot:** while the nodes run, the library saves each node's state and the messages in flight, using Chandy-Lamport. Nodes don't stop.
- **Rollback:** after a crash, every node returns to the latest complete snapshot and replays the saved messages. The result is the same as a run without crashes.
- **Coordinator:** a separate process that starts snapshots, detects crashes and starts rollbacks.

## Demo: a payment pipeline

Each part runs as its own process:

| Node | Role |
|---|---|
| `S` | Source: creates payments |
| `F1`, `F2` | Fraud checkers: flag suspicious payments, half the accounts each |
| `L` | Ledger: keeps every account's balance |
| `coord` | Coordinator |

Payments flow `S` → `F1`/`F2` → `L`.

## Running

Requires Go 1.27+ and Python 3 for the web demo.

Web demo, from the repository root:

```
python3 demo/dashboard.py
```

Open http://localhost:8000, kill `F1`, wait for `crash F1` in the log, then restart it. The log shows the rollback and the pipeline continues.

Terminal demo: kills a fraud checker, then checks the ledger matches a failure-free run:

```
cd src
go test ./harness -run Demo -v
```

Tests (about a minute):

```
cd src
go test ./...
```

## Layout

| Folder | Content |
|---|---|
| `src/messaging` | Core library: messaging, snapshots, rollback |
| `src/coordinator` | Core library: the coordinator |
| `src/cluster` | Config shared by every process |
| `src/pipeline` | The payment pipeline |
| `src/cmd/p3` | Binary that runs one node or the coordinator |
| `src/harness` | End-to-end tests that kill, pause and slow down nodes |
| `demo` | Web demo |
| `docs` | Proposal, sprint summaries, benchmark results |

## Benchmarks

Frequent snapshots slow the pipeline; rare ones lose more work in a crash.

| Snapshot interval | Slowdown | Payments redone after a crash |
|---|---|---|
| 50 ms | 10.3% | 11,086 |
| 100 ms | 5.9% | 17,861 |
| 200 ms | 4.5% | 28,104 |
| 500 ms | 3.0% | 64,689 |
| 1 s | 1.4% | 112,481 |
| 2 s | ~0% | 223,942 |

![Slowdown and redone payments per snapshot interval](docs/benchmarks/tradeoff.png)

- **Recovery:** about 440 ms from crash to 90% of normal throughput, mostly the 300 ms crash-detection timeout.
- **Snapshot time:** about 30 ms in the pipeline; 16 ms for 2 nodes, 155 ms for 32.
- **Snapshot size:** 5–10 KB.

Medians of 5 runs on an Apple M4. Slowdown varies between runs. Data and plots are in `docs/benchmarks`. To rerun (about 17 minutes; plots need `matplotlib`):

```
cd src
go test ./harness -run TestPipelineBenchmarks -runs 5 -timeout 60m -v
go test ./messaging -run '^$' -bench SnapshotLatency -benchtime 20x -count 5 > ../docs/benchmarks/scaling.txt
python3 ../docs/benchmarks/plot.py
```

## Limits

Handles:

- a node crash at any time, including during a snapshot or rollback;
- a coordinator crash and restart;
- slow links, and slow nodes mistaken for crashed ones.

Doesn't handle:

- a network partition that persists: the system waits for it to heal;
- lost or corrupted files on disk;
- malicious nodes.

Crashed nodes must be restarted externally; the library doesn't restart them.
