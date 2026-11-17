package harness

import (
	"errors"
	"fmt"

	"p3/messaging"
)

// LocalSnapshot is one node's part of a snapshot. seqs start at 1 per
// channel, so a count equals the last seq.
type LocalSnapshot struct {
	Node       messaging.NodeID
	SnapshotID uint64
	Epoch      uint64
	// last app seq sent to / received from each peer when state was recorded
	Sent     map[messaging.NodeID]uint64
	Received map[messaging.NodeID]uint64
	// in-transit messages on peer -> this node, in arrival order
	ChannelState map[messaging.NodeID][]*messaging.Message
}

// LoadSnapshot reads node's snapshot file. epoch isn't recorded yet, so it's 0.
func LoadSnapshot(nodeDir string, node messaging.NodeID, id uint64) (*LocalSnapshot, error) {
	rec, err := messaging.LoadSnapshot(nodeDir, id, node)
	if err != nil {
		return nil, err
	}
	return &LocalSnapshot{
		Node:         rec.Node,
		SnapshotID:   rec.SnapshotID,
		Sent:         rec.SentCount,
		Received:     rec.RecvCount,
		ChannelState: rec.ChannelState,
	}, nil
}

// CheckS1: for every channel i->j, each message i sent before its snapshot
// was received by j before j's snapshot or is in j's channel state, never
// both. with fifo channels:
//
//	Received_j[i] <= Sent_i[j]
//	ChannelState_j[i] == seqs Received_j[i]+1 .. Sent_i[j], in order
func CheckS1(nodes []messaging.NodeID, snaps []*LocalSnapshot) error {
	by := map[messaging.NodeID]*LocalSnapshot{}
	for _, s := range snaps {
		if _, dup := by[s.Node]; dup {
			return fmt.Errorf("S1: two local snapshots for %s", s.Node)
		}
		by[s.Node] = s
	}
	if len(snaps) == 0 {
		return errors.New("S1: no local snapshots")
	}
	id, epoch := snaps[0].SnapshotID, snaps[0].Epoch
	for _, n := range nodes {
		s, ok := by[n]
		if !ok {
			return fmt.Errorf("S1: snapshot %d has no part from %s", id, n)
		}
		if s.SnapshotID != id || s.Epoch != epoch {
			return fmt.Errorf("S1: %s's part is snapshot %d epoch %d, others are %d epoch %d",
				n, s.SnapshotID, s.Epoch, id, epoch)
		}
	}
	if len(by) != len(nodes) {
		return fmt.Errorf("S1: snapshot %d has parts from unknown nodes", id)
	}

	var errs []error
	for _, i := range nodes {
		for _, j := range nodes {
			if i == j {
				continue
			}
			if err := checkChannel(i, j, by[i], by[j]); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, j := range nodes {
		for from := range by[j].ChannelState {
			if _, ok := by[from]; !ok {
				errs = append(errs, fmt.Errorf("S1: %s has channel state from unknown node %s", j, from))
			}
		}
	}
	return errors.Join(errs...)
}

func checkChannel(i, j messaging.NodeID, si, sj *LocalSnapshot) error {
	sent := si.Sent[j]
	recv := sj.Received[i]
	cs := sj.ChannelState[i]
	ch := fmt.Sprintf("snapshot %d channel %s->%s", si.SnapshotID, i, j)
	if recv > sent {
		return fmt.Errorf("S1: %s: %s recorded receiving message %d but %s recorded sending only %d "+
			"(a received message was not sent before the snapshot)", ch, j, recv, i, sent)
	}
	if uint64(len(cs)) != sent-recv {
		return fmt.Errorf("S1: %s: %d messages in transit (sent %d, received %d) but channel state has %d",
			ch, sent-recv, sent, recv, len(cs))
	}
	for k, m := range cs {
		want := recv + uint64(k) + 1
		switch {
		case m.Type != messaging.MsgApp:
			return fmt.Errorf("S1: %s: channel state holds non-application message %v", ch, m)
		case m.From != i || m.To != j:
			return fmt.Errorf("S1: %s: channel state holds %v", ch, m)
		case m.Seq != want:
			return fmt.Errorf("S1: %s: channel state[%d] has seq %d, want %d", ch, k, m.Seq, want)
		case m.Epoch != si.Epoch:
			return fmt.Errorf("S1: %s: channel state holds %v from another epoch", ch, m)
		}
	}
	return nil
}

func InTransit(snaps []*LocalSnapshot, from, to messaging.NodeID) int {
	for _, s := range snaps {
		if s.Node == to {
			return len(s.ChannelState[from])
		}
	}
	return 0
}
