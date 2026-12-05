// Package pipeline is the demo payment pipeline.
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
	Window    int // how many transactions a checker remembers
	Threshold int
}

type Txn struct {
	ID      uint64
	Account uint32
	Amount  int64 // 1-100000
	Flagged bool  // set by the checker
}

// GenTxn depends only on (seed, i), so the source's state is just i.
func GenTxn(p Params, i uint64) Txn {
	// pseudo random but deterministic
	// if using random we can't "go back" to a previous transaction after rollback
	// i by golden ratio (walk around circle of 2^64) evenly (not only differ in lower bits)
	// splitmix64 stirs bits
	r := splitmix64(uint64(p.Seed) ^ (i * 0x9E3779B97F4A7C15))
	return Txn{ID: i, Account: uint32(r % uint64(p.Accounts)), Amount: int64((r>>32)%100000) + 1}
}

// bit mixer from Java SplittableRandom
func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// checkerFor splits accounts by parity between the two checkers.
func checkerFor(t Txn) messaging.NodeID {
	if t.Account%2 == 0 {
		return Fraud1
	}
	return Fraud2
}

// encodeTxn writes each field in order as fixed-size binary: gob per message is
// about 5x slower and backs up the pipeline.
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

// state is the GetState and RestoreState every app shares: it gob-encodes the
// app's state s, whatever its type.
type state[T any] struct{ s T }

func (a *state[T]) GetState() []byte {
	var b bytes.Buffer
	gob.NewEncoder(&b).Encode(a.s)
	return b.Bytes()
}

// RestoreState(nil) restores the initial state, i.e. rollback to snapshot 0.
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

// App is a pipeline role: its snapshot functions and a main loop.
type App interface {
	messaging.App
	Run(node *messaging.Node) // never returns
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

// source generates the transactions and sends each to its checker.
type source struct {
	state[uint64] // next txn to send
	p             Params
}

// Run bumps next before Poll, so a snapshot there counts the txn as sent. It
// keeps polling after the last txn, since a rollback can move next back.
func (s *source) Run(node *messaging.Node) {
	for {
		// s.s is the embedded state's field: the next txn
		if s.s < s.p.NumTxns {
			t := GenTxn(s.p, s.s)
			send(node, checkerFor(t), t)
			s.s++
		} else {
			time.Sleep(10 * time.Millisecond)
		}
		// the source never calls Recv, so it polls for control messages
		node.Poll()
	}
}

// send only logs errors: a send fails when the peer is down, and the rollback
// that follows discards this work anyway.
func send(node *messaging.Node, to messaging.NodeID, t Txn) {
	if err := node.Send(to, encodeTxn(t)); err != nil {
		log.Print(err)
	}
}

// checker flags an account seen more than Threshold times in its last Window txns.
type checker struct {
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

// Run sends each txn before the next Recv, so no snapshot splits the two.
func (c *checker) Run(node *messaging.Node) {
	for {
		_, b := node.Recv()
		t := decodeTxn(b)
		t.Flagged = c.check(t)
		send(node, Ledger, t)
	}
}

// ProgressEvery is how many txns the ledger records between two progress log
// lines, which the benchmarks use for throughput.
const ProgressEvery = 10000

// LedgerState is the ledger's state and its result file.
type LedgerState struct {
	Balances map[uint32]int64
	Applied  uint64 // transactions applied to balances
	Flagged  uint64
}

type ledger struct {
	state[LedgerState]
	p   Params
	out string // ledger.json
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

func (l *ledger) Run(node *messaging.Node) {
	for {
		_, b := node.Recv()
		l.apply(decodeTxn(b))
		if n := l.s.Applied + l.s.Flagged; n%ProgressEvery == 0 {
			log.Printf("recorded %d", n)
		}
		if l.s.Applied+l.s.Flagged == l.p.NumTxns {
			l.writeResult()
		}
	}
}

// RestoreState also rewrites the result: a rollback to before the end removes
// it, and one to a snapshot taken after the last txn writes it again.
func (l *ledger) RestoreState(b []byte) {
	before := l.s.Applied + l.s.Flagged
	l.state.RestoreState(b)
	log.Printf("restored from %d to %d", before, l.s.Applied+l.s.Flagged)
	l.writeResult()
}

// writeResult keeps ledger.json only while every txn is recorded.
func (l *ledger) writeResult() {
	if l.s.Applied+l.s.Flagged != l.p.NumTxns {
		os.Remove(l.out)
		return
	}
	out, _ := json.Marshal(l.s)
	if err := messaging.WriteFileAtomic(l.out, out); err != nil {
		log.Print(err)
	}
}

// Expected is the failure-free ledger, from running the pipeline in one loop.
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
