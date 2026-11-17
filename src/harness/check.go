package harness

import (
	"errors"
	"fmt"

	"p3/messaging"
)

// CheckS1: for every channel i->j, each message i sent before its snapshot
// was received by j before j's snapshot or is in j's channel state, never
// both. with fifo channels:
//
//	RecvCount_j[i] <= SentCount_i[j]
//	ChannelState_j[i] == seqs RecvCount_j[i]+1 .. SentCount_i[j], in order
func CheckS1(nodes []messaging.NodeID, snaps []*messaging.SnapshotRecord) error {
	by := map[messaging.NodeID]*messaging.SnapshotRecord{}
	for _, s := range snaps {
		if _, dup := by[s.Node]; dup {
			return fmt.Errorf("S1: two local snapshots for %s", s.Node)
		}
		by[s.Node] = s
	}
	if len(snaps) == 0 {
		return errors.New("S1: no local snapshots")
	}
	id := snaps[0].SnapshotID
	for _, n := range nodes {
		s, ok := by[n]
		if !ok {
			return fmt.Errorf("S1: snapshot %d has no part from %s", id, n)
		}
		if s.SnapshotID != id {
			return fmt.Errorf("S1: %s's part is snapshot %d, others are %d", n, s.SnapshotID, id)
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

func checkChannel(i, j messaging.NodeID, si, sj *messaging.SnapshotRecord) error {
	sent := si.SentCount[j]
	recv := sj.RecvCount[i]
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
		}
	}
	return nil
}

func InTransit(snaps []*messaging.SnapshotRecord, from, to messaging.NodeID) int {
	for _, s := range snaps {
		if s.Node == to {
			return len(s.ChannelState[from])
		}
	}
	return 0
}
