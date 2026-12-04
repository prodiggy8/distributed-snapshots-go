// package pipeline is the demo payment pipeline.
//
//	S --(even accounts)--> F1 --\
//	  \-(odd accounts)---> F2 ---> L
package pipeline

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"p3/messaging"
)

const (
	Source  messaging.NodeID = "S"
	Fraud1  messaging.NodeID = "F1"
	Fraud2  messaging.NodeID = "F2"
	Ledger  messaging.NodeID = "L"
	CoordID messaging.NodeID = "coord"
)

var Nodes = []messaging.NodeID{Source, Fraud1, Fraud2, Ledger}

type Params struct {
	Seed      int64
	NumTxns   uint64
	Accounts  uint32
	Window    int // how many transations a checker remembers
	Threshold int
}

type Txn struct {
	ID      uint64
	Account uint32
	Amount  int64 // cents, 1..100000
	Flagged bool  // set by the checker
}

// GenTxn depends only on (seed, i), so the source's state is just i.
func GenTxn(p Params, i uint64) Txn {
	// pseudo random but deterministic
	// if using random, we can't "go back" to a previous transaction after rollback
	// i by golden ration (walk around circle of 2^64) evenly (not only differ in lower bits)
	// splitmix64 stirs bits
	r := splitmix64(uint64(p.Seed) ^ (i * 0x9E3779B97F4A7C15))
	// amount needs to be much less
	return Txn{ID: i, Account: uint32(r % uint64(p.Accounts)), Amount: int64((r>>32)%100000) + 1}
}

// bit mixer from Java SplittableRandom
func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// which checker to send txn?
func checkerFor(t Txn) messaging.NodeID {
	if t.Account%2 == 0 {
		return Fraud1
	}
	return Fraud2
}

// txns use fixed-size binary: gob per message is ~5x slower and backs up the pipeline
// just write each field in order as bytes
func encodeTxn(t Txn) []byte {
	b, _ := binary.Append(nil, binary.BigEndian, t)
	return b
}

func decodeTxn(b []byte) (t Txn) {
	if _, err := binary.Decode(b, binary.BigEndian, &t); err != nil {
		panic(fmt.Sprintf("pipeline: bad txn: %v", err))
	}
	return t
}

// all three apps (source, checker, ledger) use it, so it's here instead of each app.
// all it does is encode/decode the state to/from bytes, so it can be written to disk or sent over the network.
// the state still depends on the app
type state[T any] struct{ s T }

func (a *state[T]) GetState() []byte {
	var b bytes.Buffer
	gob.NewEncoder(&b).Encode(a.s)
	return b.Bytes()
}

// RestoreState(nil) is the initial state (rollback to snapshot 0).
func (a *state[T]) RestoreState(b []byte) {
	var s T
	if b == nil {
		a.s = s
		return
	}
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&s); err != nil {
		panic(fmt.Sprintf("pipeline: corrupt state: %v", err))
	}
	a.s = s
}

type App interface {
	messaging.App
	// this is the main loop of the app
	Run(node *messaging.Node) error
}

// NewApp returns the role for id; the ledger writes its result into dir.
func NewApp(id messaging.NodeID, p Params, dir string) App {
	switch id {
	case Source:
		return &source{p: p}
	case Ledger:
		return &ledger{p: p, out: filepath.Join(dir, "ledger.json")}
	}
	return &checker{p: p}
}

// SOURCE - sends transactions to checker

type source struct {
	state[uint64] // next txn to send
	p             Params
}

// next is bumped before Poll, so a snapshot taken there counts the txn as sent.
// it keeps polling after the last txn, since a rollback can move next back.
func (s *source) Run(node *messaging.Node) error {
	for {
		// Go quirk: state has no name just type, so we call s.s directly
		// s in this case is uint64
		if s.s < s.p.NumTxns {
			t := GenTxn(s.p, s.s)
			send(node, checkerFor(t), t)
			s.s++
		} else {
			time.Sleep(10 * time.Millisecond)
		}
		// hack: S doesn't receive, so we need to poll to handle control messages
		node.Poll()
	}
}

// send only logs errors: a send fails when the peer is down, and the rollback
// that follows its crash or restart discards this work anyway.
func send(node *messaging.Node, to messaging.NodeID, t Txn) {
	if err := node.Send(to, encodeTxn(t)); err != nil {
		log.Print(err)
	}
}

// checker flags an account seen more than Threshold times in its last Window txns.
type checker struct {
	// s (generic T) becomes array of int
	state[[]uint32] // accounts of the last txns, oldest first
	p               Params
}

func (c *checker) check(t Txn) bool {
	c.s = append(c.s, t.Account)
	if len(c.s) > c.p.Window {
		c.s = c.s[1:]
	}
	n := 0
	for _, a := range c.s {
		if a == t.Account {
			n++
		}
	}
	return n > c.p.Threshold
}

// recv and forward happen between two Recvs, so a snapshot never splits them.
func (c *checker) Run(node *messaging.Node) error {
	for {
		_, b, err := node.Recv()
		if err != nil {
			return err
		}
		t := decodeTxn(b)
		t.Flagged = c.check(t)
		send(node, Ledger, t)
	}
}

// ProgressEvery is how many transactions the ledger records between two
// progress lines in its log. the benchmarks compute throughput from them.
const ProgressEvery = 10000

type LedgerState struct {
	Balances map[uint32]int64
	Applied  uint64 // transactions applied to balances
	Flagged  uint64
}

type ledger struct {
	state[LedgerState]
	p   Params
	out string // path of ledger's result
}

func (l *ledger) apply(t Txn) {
	switch {
	case t.Flagged:
		l.s.Flagged++
	case l.s.Balances == nil:
		l.s.Balances = map[uint32]int64{t.Account: t.Amount}
		l.s.Applied++
	default:
		l.s.Balances[t.Account] += t.Amount
		l.s.Applied++
	}
}

func (l *ledger) Run(node *messaging.Node) error {
	for {
		_, b, err := node.Recv()
		if err != nil {
			return err
		}
		l.apply(decodeTxn(b))
		if n := l.s.Applied + l.s.Flagged; n%ProgressEvery == 0 {
			log.Printf("recorded %d", n)
		}
		if l.s.Applied+l.s.Flagged == l.p.NumTxns {
			// we're done!
			l.writeResult()
		}
	}
}

// dead code ahead
// only case we would need 238 is if ledger restarts after done (block because no new txns)
// but if that happened then the result is already there
func (l *ledger) RestoreState(b []byte) {
	before := l.s.Applied + l.s.Flagged
	l.state.RestoreState(b)
	log.Printf("restored from %d to %d", before, l.s.Applied+l.s.Flagged)
	l.writeResult()
}

// the result file exists only while every txn is recorded
func (l *ledger) writeResult() {
	if l.s.Applied+l.s.Flagged != l.p.NumTxns {
		os.Remove(l.out)
		return
	}
	out, _ := json.Marshal(l.s)
	if err := os.WriteFile(l.out, out, 0o644); err != nil {
		log.Print(err)
	}
}

// Run entire pipeline in a loop (no network or anything else)
func Expected(p Params) LedgerState {
	cs := map[messaging.NodeID]*checker{Fraud1: {p: p}, Fraud2: {p: p}}
	l := &ledger{p: p}
	for i := uint64(0); i < p.NumTxns; i++ {
		t := GenTxn(p, i)
		t.Flagged = cs[checkerFor(t)].check(t)
		l.apply(t)
	}
	return l.s
}

// Config is the whole cluster's config: one json file read by every process
// (p3 -id X) and written by the harness.
type Config struct {
	Dir   string                      // each process uses Dir/<id>
	Addrs map[messaging.NodeID]string // listen address of every process
	// this is a proxy to delay the traffic between two processes, so the harness can simulate network partitions
	Via    map[messaging.NodeID]map[messaging.NodeID]string // Via[a][b]: address a dials for b (a proxy)
	Params Params

	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
}

// Peers is the address id dials for every other process.
func (c Config) Peers(id messaging.NodeID) map[messaging.NodeID]string {
	peers := map[messaging.NodeID]string{}
	for p, a := range c.Addrs {
		if p != id {
			peers[p] = a
		}
	}
	for p, a := range c.Via[id] {
		peers[p] = a
	}
	return peers
}
