# Snapshot and Rollback

A Go library that helps a group of programs recover from crashes.

Team: Allen Liu (allenl2) and Gustavo Grancieiro Ramalho (gramalho)

## What it does

Several programs (we call them **nodes**) work together by sending messages. If one node crashes, it loses everything in its memory, and the others no longer agree with it.

Our library solves this in two steps:

1. **Snapshot.** While the system runs, the library regularly saves the state of every node to disk. It also saves the messages that were sent but had not arrived yet. We use the Chandy-Lamport algorithm, so the nodes do not have to stop.
2. **Rollback.** After a crash, every node goes back to the last complete snapshot. The saved messages are delivered again, and the work continues. The final result is the same as if nothing had crashed.

One extra program, the **coordinator**, starts the snapshots, notices crashes, and starts the rollbacks.

## The demo: a payment system

The demo uses the library to process payments. Each part is a separate program:

| Name in the program | Part | Job |
|---|---|---|
| `S` | Source | Creates the payments |
| `F1`, `F2` | Fraud checkers | Mark suspicious payments. Each one checks half of the accounts |
| `L` | Ledger | Keeps the balance of every account |
| `coord` | Coordinator | Starts snapshots and rollbacks |

Payments go from the source to a fraud checker, and then to the ledger.

## How to run it

You need Go 1.27 or newer. The web page also needs Python 3.

### Demo in the browser

From the main folder of this repository:

```
python3 demo/dashboard.py
```

1. Open http://localhost:8000. The payment system is already running.
2. Click **kill** next to `F1`.
3. Wait until the log shows `crash F1`, then click **restart** next to `F1`.
4. The log shows the rollback, and the system continues.

### Demo in the terminal

This demo crashes a fraud checker by itself. At the end, it checks that the ledger is the same as in a run without a crash.

```
cd src
go test ./harness -run Demo -v
```

### Tests

```
cd src
go test ./...
```

This takes about one minute.

## Where to find things

| Folder | Content |
|---|---|
| `src/messaging` | **Core library:** sends messages, takes snapshots, and rolls nodes back |
| `src/coordinator` | **Core library:** the coordinator |
| `src/pipeline` | The payment system used in the demo |
| `src/cmd/p3` | The main program. It starts one node or the coordinator |
| `src/harness` | Tests of the whole system. They stop, pause, and slow down nodes on purpose |
| `demo` | The web page for the demo |
| `docs` | Proposal, sprint summaries, and benchmark results |

The tests in `src/messaging` check the library alone, without the payment system.

## Benchmark results

How often should the system take a snapshot? Frequent snapshots slow the system down a little. Rare snapshots mean more work is lost in a crash.

| Time between snapshots | Slower than without snapshots | Payments redone after a crash |
|---|---|---|
| 0.05 seconds | 10.3% | 11,086 |
| 0.1 seconds | 5.9% | 17,861 |
| 0.2 seconds | 4.5% | 28,104 |
| 0.5 seconds | 3.0% | 64,689 |
| 1 second | 1.4% | 112,481 |
| 2 seconds | about 0% | 223,942 |

![Slowdown and redone payments for each time between snapshots](docs/benchmarks/tradeoff.png)

Other results:

- **Recovery time:** about 0.44 seconds from the crash until the system is back to at least 90% of its normal speed. Most of this is the 0.3 seconds the coordinator waits before it decides that a node has crashed.
- **Time to take a snapshot:** about 0.03 seconds in the payment system. With more nodes it takes longer: 0.016 seconds for 2 nodes and 0.155 seconds for 32 nodes.
- **Size of a snapshot:** 5 to 10 kilobytes on disk.

Each number is the middle value (median) of 5 runs on one laptop (Apple M4). The slowdown numbers vary between runs, so small differences do not mean much. All results and plots are in `docs/benchmarks`.

To run the benchmarks again (about 17 minutes):

```
cd src
go test ./harness -run TestPipelineBenchmarks -runs 5 -timeout 60m -v
go test ./messaging -run '^$' -bench SnapshotLatency -benchtime 20x -count 5 > ../docs/benchmarks/scaling.txt
python3 ../docs/benchmarks/plot.py
```

The last command draws the plots. It needs the Python package `matplotlib`.

## What it can and cannot handle

It can handle:

- A node that crashes at any time, even during a snapshot or a rollback.
- A coordinator that crashes and starts again.
- Slow messages, and a slow node that is mistaken for a crashed one.

It cannot handle:

- A network that stays split. The system waits until the connection is back.
- Lost or damaged files on disk.
- Nodes that send wrong messages on purpose.

A crashed node must be started again by a person or another program. The library does not restart it.
