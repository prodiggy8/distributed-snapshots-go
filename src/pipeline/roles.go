package pipeline

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sync"
	"time"

	"p3/messaging"
)

// GetState/RestoreState run inside node.Recv/Poll on the app's goroutine, so
// only state read from elsewhere (the ledger's) needs a lock.
type App interface {
	GetState() []byte
	RestoreState(state []byte)
	Run(node *messaging.Node) error
}

func NewApp(id messaging.NodeID, p Params) (App, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	switch id {
	case Source:
		return &SourceApp{p: p}, nil
	case Fraud1, Fraud2:
		return &CheckerApp{p: p}, nil
	case Ledger:
		return NewLedgerApp(p), nil
	}
	return nil, fmt.Errorf("pipeline: unknown node %q", id)
}

func encodeGob(v any) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeGob(b []byte, v any) {
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(v); err != nil {
		panic(fmt.Sprintf("pipeline: corrupt state: %v", err))
	}
}

type SourceApp struct {
	p    Params
	Rate float64 // txns/sec, 0 = unlimited
	next uint64
}

func (s *SourceApp) GetState() []byte      { return encodeGob(s.next) }
func (s *SourceApp) RestoreState(b []byte) { decodeGob(b, &s.next) }

// Send polls before sending and next is bumped after, so a snapshot taken
// inside Send counts the txn as not yet sent.
func (s *SourceApp) Run(node *messaging.Node) error {
	var tick *time.Ticker
	if s.Rate > 0 {
		tick = time.NewTicker(time.Duration(float64(time.Second) / s.Rate))
		defer tick.Stop()
	}
	for s.next < s.p.NumTxns {
		if tick != nil {
			<-tick.C
		}
		t := GenTxn(s.p, s.next)
		if err := node.Send(CheckerFor(t.Account), EncodeTxn(t)); err != nil {
			return err
		}
		s.next++
	}
	// done sending; keep handling snapshot messages
	for {
		if _, _, err := node.Recv(); err != nil {
			return err
		}
	}
}

// CheckerApp flags an account seen more than Threshold times in the last
// Window txns and forwards every txn to the ledger.
type CheckerApp struct {
	p      Params
	window []uint32 // oldest first
}

func (c *CheckerApp) GetState() []byte { return encodeGob(c.window) }
func (c *CheckerApp) RestoreState(b []byte) {
	c.window = nil
	decodeGob(b, &c.window)
}

func (c *CheckerApp) check(t Txn) bool {
	c.window = append(c.window, t.Account)
	if len(c.window) > c.p.Window {
		c.window = c.window[len(c.window)-c.p.Window:]
	}
	n := 0
	for _, a := range c.window {
		if a == t.Account {
			n++
		}
	}
	return n > c.p.Threshold
}

// todo: Send now polls, so a snapshot can land between Recv and Send; t is
// then received but not forwarded and would be lost on rollback.
func (c *CheckerApp) Run(node *messaging.Node) error {
	for {
		_, payload, err := node.Recv()
		if err != nil {
			return err
		}
		t, err := DecodeTxn(payload)
		if err != nil {
			return err
		}
		t.Flagged = c.check(t)
		if err := node.Send(Ledger, EncodeTxn(t)); err != nil {
			return err
		}
	}
}

type LedgerState struct {
	Balances map[uint32]int64
	Applied  uint64
	Flagged  uint64
	// lowest txn id accepted next from each checker (catches dups/reordering)
	MinNext map[messaging.NodeID]uint64
}

func (s LedgerState) Done(p Params) bool { return s.Applied+s.Flagged == p.NumTxns }

func (s LedgerState) Equal(o LedgerState) bool {
	if s.Applied != o.Applied || s.Flagged != o.Flagged || len(s.Balances) != len(o.Balances) {
		return false
	}
	for k, v := range s.Balances {
		if ov, ok := o.Balances[k]; !ok || ov != v {
			return false
		}
	}
	return true
}

type LedgerApp struct {
	p Params

	mu   sync.Mutex
	st   LedgerState
	done chan struct{} // closed once complete
}

func NewLedgerApp(p Params) *LedgerApp {
	return &LedgerApp{p: p, st: emptyLedger(), done: make(chan struct{})}
}

func emptyLedger() LedgerState {
	return LedgerState{Balances: map[uint32]int64{}, MinNext: map[messaging.NodeID]uint64{}}
}

func (l *LedgerApp) GetState() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	return encodeGob(l.st)
}

func (l *LedgerApp) RestoreState(b []byte) {
	st := emptyLedger()
	decodeGob(b, &st)
	l.mu.Lock()
	l.st = st
	l.mu.Unlock()
}

func (l *LedgerApp) State() LedgerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := emptyLedger()
	out.Applied, out.Flagged = l.st.Applied, l.st.Flagged
	for k, v := range l.st.Balances {
		out.Balances[k] = v
	}
	for k, v := range l.st.MinNext {
		out.MinNext[k] = v
	}
	return out
}

func (l *LedgerApp) Done() <-chan struct{} { return l.done }

func (l *LedgerApp) apply(from messaging.NodeID, t Txn) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.ID < l.st.MinNext[from] {
		return fmt.Errorf("pipeline: ledger got txn %d from %s, expected >= %d (duplicate or reordered)",
			t.ID, from, l.st.MinNext[from])
	}
	l.st.MinNext[from] = t.ID + 1
	if t.Flagged {
		l.st.Flagged++
	} else {
		l.st.Balances[t.Account] += t.Amount
		l.st.Applied++
	}
	if l.st.Done(l.p) {
		select {
		case <-l.done:
		default:
			close(l.done)
		}
	}
	return nil
}

// a duplicate or out-of-order txn is a library bug and stops the ledger.
func (l *LedgerApp) Run(node *messaging.Node) error {
	for {
		from, payload, err := node.Recv()
		if err != nil {
			return err
		}
		t, err := DecodeTxn(payload)
		if err != nil {
			return err
		}
		if err := l.apply(from, t); err != nil {
			return err
		}
	}
}

// Expected is the ledger of a failure-free run (S4). it's unique: each
// checker sees its txns in source order and balances are sums.
func Expected(p Params) LedgerState {
	checkers := map[messaging.NodeID]*CheckerApp{
		Fraud1: {p: p},
		Fraud2: {p: p},
	}
	l := NewLedgerApp(p)
	for i := uint64(0); i < p.NumTxns; i++ {
		t := GenTxn(p, i)
		c := CheckerFor(t.Account)
		t.Flagged = checkers[c].check(t)
		if err := l.apply(c, t); err != nil {
			panic(err)
		}
	}
	return l.State()
}
