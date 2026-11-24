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
	Window    int // k in the proposal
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
	r := splitmix64(uint64(p.Seed) ^ (i * 0x9E3779B97F4A7C15))
	return Txn{ID: i, Account: uint32(r % uint64(p.Accounts)), Amount: int64((r>>32)%100000) + 1}
}

func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

func checkerFor(t Txn) messaging.NodeID {
	if t.Account%2 == 0 {
		return Fraud1
	}
	return Fraud2
}

// txns use fixed-size binary: gob per message is ~5x slower and backs up the pipeline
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

// state gives a role GetState/RestoreState for any gob-encodable state.
// both run inside Recv/Poll on the role's own goroutine, so no lock is needed.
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

type source struct {
	state[uint64] // next txn to send
	p             Params
}

// next is bumped before Poll, so a snapshot taken there counts the txn as sent.
// it keeps polling after the last txn, since a rollback can move next back.
func (s *source) Run(node *messaging.Node) error {
	for {
		if s.s < s.p.NumTxns {
			t := GenTxn(s.p, s.s)
			send(node, checkerFor(t), t)
			s.s++
		} else {
			time.Sleep(10 * time.Millisecond)
		}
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

type LedgerState struct {
	Balances map[uint32]int64
	Applied  uint64
	Flagged  uint64
}

type ledger struct {
	state[LedgerState]
	p   Params
	out string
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
		if l.s.Applied+l.s.Flagged == l.p.NumTxns {
			l.writeResult()
		}
	}
}

// RestoreState also syncs the result file, so it never shows a result from
// before a rollback.
func (l *ledger) RestoreState(b []byte) {
	l.state.RestoreState(b)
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

// Expected is the ledger of a failure-free run (S4). it's unique: each
// checker sees its txns in source order and balances are sums.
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
	Dir    string                                           // each process uses Dir/<id>
	Addrs  map[messaging.NodeID]string                      // listen address of every process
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
