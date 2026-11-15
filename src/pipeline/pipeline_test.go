package pipeline

import (
	"errors"
	"sync"
	"testing"
	"time"

	"p3/messaging"
)

var testParams = Params{Seed: 42, NumTxns: 5000, Accounts: 40, Window: 20, Threshold: 2}

func TestTxnRoundTrip(t *testing.T) {
	for _, want := range []Txn{{ID: 7, Account: 3, Amount: 99999}, {ID: 1 << 40, Account: 1<<32 - 1, Amount: 1, Flagged: true}} {
		got, err := DecodeTxn(EncodeTxn(want))
		if err != nil || got != want {
			t.Fatalf("round trip %+v -> %+v (%v)", want, got, err)
		}
	}
	if _, err := DecodeTxn([]byte{1, 2}); err == nil {
		t.Fatal("short payload accepted")
	}
}

func TestGenTxnDeterministic(t *testing.T) {
	other := testParams
	other.Seed++
	differs := false
	for i := uint64(0); i < 100; i++ {
		a, b := GenTxn(testParams, i), GenTxn(testParams, i)
		if a != b {
			t.Fatalf("txn %d differs between calls: %+v vs %+v", i, a, b)
		}
		if a.Account >= testParams.Accounts || a.Amount < 1 || a.Amount > 100000 {
			t.Fatalf("txn out of range: %+v", a)
		}
		if GenTxn(other, i) != a {
			differs = true
		}
	}
	if !differs {
		t.Fatal("different seeds give the same transactions")
	}
}

func TestExpectedFlagsSomeButNotAll(t *testing.T) {
	e := Expected(testParams)
	if !e.Done(testParams) {
		t.Fatalf("expected ledger incomplete: %+v", e)
	}
	if e.Flagged == 0 || e.Applied == 0 {
		t.Fatalf("workload should flag some transactions: applied=%d flagged=%d", e.Applied, e.Flagged)
	}
	if !e.Equal(Expected(testParams)) {
		t.Fatal("Expected is not deterministic")
	}
}

func TestStateRoundTrip(t *testing.T) {
	c := &CheckerApp{p: testParams}
	for i := uint64(0); i < 50; i++ {
		c.check(GenTxn(testParams, i))
	}
	c2 := &CheckerApp{p: testParams}
	c2.RestoreState(c.GetState())
	if a, b := c.State(), c2.State(); a.Seen != b.Seen || a.Flagged != b.Flagged || len(a.Window) != len(b.Window) {
		t.Fatalf("checker state %+v restored as %+v", a, b)
	}

	l := NewLedgerApp(testParams)
	l.apply(Fraud1, Txn{ID: 1, Account: 2, Amount: 5})
	l2 := NewLedgerApp(testParams)
	l2.RestoreState(l.GetState())
	if !l.State().Equal(l2.State()) {
		t.Fatalf("ledger state %+v restored as %+v", l.State(), l2.State())
	}
	// restoring an empty ledger must leave usable maps
	l3 := NewLedgerApp(testParams)
	l3.RestoreState(NewLedgerApp(testParams).GetState())
	if err := l3.apply(Fraud2, Txn{ID: 3, Account: 1, Amount: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestLedgerRejectsDuplicate(t *testing.T) {
	l := NewLedgerApp(testParams)
	if err := l.apply(Fraud1, Txn{ID: 5, Account: 2, Amount: 1}); err != nil {
		t.Fatal(err)
	}
	if err := l.apply(Fraud2, Txn{ID: 3, Account: 1, Amount: 1}); err != nil {
		t.Fatalf("lower ID on another channel is fine: %v", err)
	}
	if err := l.apply(Fraud1, Txn{ID: 5, Account: 2, Amount: 1}); err == nil {
		t.Fatal("duplicate accepted")
	}
}

// memNet: in-memory fifo network, one queue per node
type memNet struct {
	mu     sync.Mutex
	queues map[messaging.NodeID]chan memMsg
	closed bool
}

type memMsg struct {
	from    messaging.NodeID
	payload []byte
}

var errClosed = errors.New("memnet closed")

func newMemNet() *memNet {
	n := &memNet{queues: map[messaging.NodeID]chan memMsg{}}
	for _, id := range Nodes {
		n.queues[id] = make(chan memMsg, 1<<16)
	}
	return n
}

func (n *memNet) close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.closed {
		n.closed = true
		for _, q := range n.queues {
			close(q)
		}
	}
}

type memEP struct {
	n            *memNet
	id           messaging.NodeID
	rollbackOnce bool // next Recv returns ErrRolledBack once
}

func (e *memEP) Send(to messaging.NodeID, p []byte) error {
	e.n.mu.Lock()
	defer e.n.mu.Unlock()
	if e.n.closed {
		return errClosed
	}
	e.n.queues[to] <- memMsg{e.id, append([]byte(nil), p...)}
	return nil
}

func (e *memEP) Recv() (messaging.NodeID, []byte, error) {
	if e.rollbackOnce {
		e.rollbackOnce = false
		return "", nil, ErrRolledBack
	}
	m, ok := <-e.n.queues[e.id]
	if !ok {
		return "", nil, errClosed
	}
	return m.from, m.payload, nil
}

func TestPipelineMatchesExpected(t *testing.T) {
	n := newMemNet()
	ledger := NewLedgerApp(testParams)
	apps := map[messaging.NodeID]App{Ledger: ledger}
	for _, id := range []messaging.NodeID{Source, Fraud1, Fraud2} {
		a, err := NewApp(id, testParams)
		if err != nil {
			t.Fatal(err)
		}
		apps[id] = a
	}
	errs := make(chan error, len(apps))
	for id, a := range apps {
		ep := &memEP{n: n, id: id, rollbackOnce: id == Fraud2}
		go func() { errs <- a.Run(ep) }()
	}
	select {
	case <-ledger.Done():
	case err := <-errs:
		t.Fatalf("role stopped early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatalf("ledger not done: %+v", ledger.State())
	}
	n.close()
	for range apps {
		if err := <-errs; !errors.Is(err, errClosed) {
			t.Fatalf("role failed: %v", err)
		}
	}
	if got, want := ledger.State(), Expected(testParams); !got.Equal(want) {
		t.Fatalf("ledger applied=%d flagged=%d, want applied=%d flagged=%d",
			got.Applied, got.Flagged, want.Applied, want.Flagged)
	}
}

func TestNewAppRejectsBadInput(t *testing.T) {
	if _, err := NewApp("X", testParams); err == nil {
		t.Fatal("unknown node accepted")
	}
	if _, err := NewApp(Source, Params{}); err == nil {
		t.Fatal("zero params accepted")
	}
}
