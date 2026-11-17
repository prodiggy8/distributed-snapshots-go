package pipeline

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"time"

	"p3/messaging"
)

type App interface {
	GetState() []byte
	RestoreState(state []byte)
	// runs until the endpoint fails with something other than ErrRolledBack
	Run(ep Endpoint) error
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

func recv(ep Endpoint) (messaging.NodeID, []byte, error) {
	for {
		from, payload, err := ep.Recv()
		if errors.Is(err, ErrRolledBack) {
			continue
		}
		return from, payload, err
	}
}

type SourceApp struct {
	p    Params
	Rate float64 // txns/sec, 0 = unlimited

	mu   sync.Mutex
	next uint64
}

type sourceState struct{ Next uint64 }

func (s *SourceApp) GetState() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return encodeGob(sourceState{s.next})
}

func (s *SourceApp) RestoreState(b []byte) {
	var st sourceState
	decodeGob(b, &st)
	s.mu.Lock()
	s.next = st.Next
	s.mu.Unlock()
}

func (s *SourceApp) Next() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.next
}

// next is bumped before Poll, so a snapshot taken there counts the txn as sent.
func (s *SourceApp) Run(ep Endpoint) error {
	var tick *time.Ticker
	if s.Rate > 0 {
		tick = time.NewTicker(time.Duration(float64(time.Second) / s.Rate))
		defer tick.Stop()
	}
	poller, _ := ep.(Poller)
	for {
		i := s.Next()
		if i >= s.p.NumTxns {
			// done sending; keep the library serviced (markers, rollback)
			if _, _, err := recv(ep); err != nil {
				return err
			}
			continue
		}
		if tick != nil {
			<-tick.C
		}
		t := GenTxn(s.p, i)
		if err := ep.Send(CheckerFor(t.Account), EncodeTxn(t)); err != nil {
			if errors.Is(err, ErrRolledBack) {
				continue
			}
			return err
		}
		s.mu.Lock()
		s.next = i + 1
		s.mu.Unlock()
		if poller != nil {
			poller.Poll()
		}
	}
}

// CheckerApp flags an account seen more than Threshold times in the last
// Window txns and forwards every txn to the ledger.
type CheckerApp struct {
	p Params

	mu sync.Mutex
	st CheckerState
}

type CheckerState struct {
	Window  []uint32 // oldest first
	Seen    uint64
	Flagged uint64
}

func (c *CheckerApp) GetState() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return encodeGob(c.st)
}

func (c *CheckerApp) RestoreState(b []byte) {
	var st CheckerState
	decodeGob(b, &st)
	c.mu.Lock()
	c.st = st
	c.mu.Unlock()
}

func (c *CheckerApp) State() CheckerState {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.st
	st.Window = append([]uint32(nil), c.st.Window...)
	return st
}

func (c *CheckerApp) check(t Txn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.st.Window = append(c.st.Window, t.Account)
	if len(c.st.Window) > c.p.Window {
		c.st.Window = c.st.Window[len(c.st.Window)-c.p.Window:]
	}
	n := 0
	for _, a := range c.st.Window {
		if a == t.Account {
			n++
		}
	}
	c.st.Seen++
	flagged := n > c.p.Threshold
	if flagged {
		c.st.Flagged++
	}
	return flagged
}

// processing and forwarding happen between two Recvs, so a snapshot
// (taken inside Recv) never splits them.
func (c *CheckerApp) Run(ep Endpoint) error {
	for {
		_, payload, err := recv(ep)
		if err != nil {
			return err
		}
		t, err := DecodeTxn(payload)
		if err != nil {
			return err
		}
		t.Flagged = c.check(t)
		if err := ep.Send(Ledger, EncodeTxn(t)); err != nil && !errors.Is(err, ErrRolledBack) {
			return err
		}
	}
}

type LedgerState struct {
	Balances map[uint32]int64
	Applied  uint64
	Flagged  uint64
	// last txn id per checker; ids must increase per channel (catches dups)
	LastID map[messaging.NodeID]uint64
	HasID  map[messaging.NodeID]bool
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
	return LedgerState{
		Balances: map[uint32]int64{},
		LastID:   map[messaging.NodeID]uint64{},
		HasID:    map[messaging.NodeID]bool{},
	}
}

func (l *LedgerApp) GetState() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	return encodeGob(l.st)
}

func (l *LedgerApp) RestoreState(b []byte) {
	st := emptyLedger()
	decodeGob(b, &st)
	// gob leaves empty maps nil
	if st.Balances == nil {
		st.Balances = map[uint32]int64{}
	}
	if st.LastID == nil {
		st.LastID = map[messaging.NodeID]uint64{}
	}
	if st.HasID == nil {
		st.HasID = map[messaging.NodeID]bool{}
	}
	l.mu.Lock()
	l.st = st
	l.mu.Unlock()
}

func (l *LedgerApp) State() LedgerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return copyLedger(l.st)
}

func copyLedger(s LedgerState) LedgerState {
	out := emptyLedger()
	out.Applied, out.Flagged = s.Applied, s.Flagged
	for k, v := range s.Balances {
		out.Balances[k] = v
	}
	for k, v := range s.LastID {
		out.LastID[k] = v
	}
	for k, v := range s.HasID {
		out.HasID[k] = v
	}
	return out
}

func (l *LedgerApp) Done() <-chan struct{} { return l.done }

func (l *LedgerApp) apply(from messaging.NodeID, t Txn) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.st.HasID[from] && t.ID <= l.st.LastID[from] {
		return fmt.Errorf("pipeline: ledger got txn %d from %s after txn %d (duplicate or reordered)",
			t.ID, from, l.st.LastID[from])
	}
	l.st.HasID[from] = true
	l.st.LastID[from] = t.ID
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
func (l *LedgerApp) Run(ep Endpoint) error {
	for {
		from, payload, err := recv(ep)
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
