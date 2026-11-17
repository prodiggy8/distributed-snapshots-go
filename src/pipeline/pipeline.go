// package pipeline is the demo payment pipeline.
//
//	S --(even accounts)--> F1 --\
//	  \-(odd accounts)---> F2 ---> L
package pipeline

import (
	"encoding/binary"
	"errors"
	"fmt"

	"p3/messaging"
)

const (
	Source  messaging.NodeID = "S"
	Fraud1  messaging.NodeID = "F1"
	Fraud2  messaging.NodeID = "F2"
	Ledger  messaging.NodeID = "L"
	CoordID messaging.NodeID = "coord"
)

// Nodes excludes the coordinator.
var Nodes = []messaging.NodeID{Source, Fraud1, Fraud2, Ledger}

// Endpoint is satisfied by *messaging.Node.
type Endpoint interface {
	Send(to messaging.NodeID, payload []byte) error
	Recv() (from messaging.NodeID, payload []byte, err error)
}

// Poller is optional; the source polls after each send so a send-only node
// still handles snapshot messages.
type Poller interface{ Poll() }

// ErrRolledBack: Recv returns it after the state was replaced; roles just continue.
var ErrRolledBack = errors.New("pipeline: rolled back")

// Params must be the same on every node.
type Params struct {
	Seed      int64
	NumTxns   uint64
	Accounts  uint32
	Window    int // k in the proposal
	Threshold int
}

func (p Params) Validate() error {
	switch {
	case p.NumTxns == 0:
		return errors.New("pipeline: NumTxns must be > 0")
	case p.Accounts == 0:
		return errors.New("pipeline: Accounts must be > 0")
	case p.Window <= 0:
		return errors.New("pipeline: Window must be > 0")
	case p.Threshold <= 0:
		return errors.New("pipeline: Threshold must be > 0")
	}
	return nil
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
	return Txn{
		ID:      i,
		Account: uint32(r % uint64(p.Accounts)),
		Amount:  int64((r>>32)%100000) + 1,
	}
}

func CheckerFor(account uint32) messaging.NodeID {
	if account%2 == 0 {
		return Fraud1
	}
	return Fraud2
}

func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

const txnSize = 8 + 4 + 8 + 1

func EncodeTxn(t Txn) []byte {
	b := make([]byte, txnSize)
	binary.BigEndian.PutUint64(b[0:], t.ID)
	binary.BigEndian.PutUint32(b[8:], t.Account)
	binary.BigEndian.PutUint64(b[12:], uint64(t.Amount))
	if t.Flagged {
		b[20] = 1
	}
	return b
}

func DecodeTxn(b []byte) (Txn, error) {
	if len(b) != txnSize {
		return Txn{}, fmt.Errorf("pipeline: bad txn payload length %d", len(b))
	}
	return Txn{
		ID:      binary.BigEndian.Uint64(b[0:]),
		Account: binary.BigEndian.Uint32(b[8:]),
		Amount:  int64(binary.BigEndian.Uint64(b[12:])),
		Flagged: b[20] == 1,
	}, nil
}
