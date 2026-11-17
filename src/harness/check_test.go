package harness

import (
	"strings"
	"testing"

	"p3/messaging"
	"p3/pipeline"
)

func app(from, to messaging.NodeID, seq uint64) *messaging.Message {
	m := messaging.NewAppMessage(from, to, nil)
	m.Seq = seq
	return m
}

// valid snapshot: S sent 10/8 to F1/F2, F1 and F2 forwarded 9/7, L got 9
// from F1 and 4 from F2, so F2->L holds 5..7.
func consistent() []*messaging.SnapshotRecord {
	mk := func(n messaging.NodeID) *messaging.SnapshotRecord {
		return &messaging.SnapshotRecord{Node: n, SnapshotID: 3,
			SentCount: map[messaging.NodeID]uint64{}, RecvCount: map[messaging.NodeID]uint64{},
			ChannelState: map[messaging.NodeID][]*messaging.Message{}}
	}
	s, f1, f2, l := mk("S"), mk("F1"), mk("F2"), mk("L")
	s.SentCount["F1"], s.SentCount["F2"] = 10, 8
	f1.RecvCount["S"], f1.SentCount["L"] = 9, 9
	f1.ChannelState["S"] = []*messaging.Message{app("S", "F1", 10)}
	f2.RecvCount["S"], f2.SentCount["L"] = 8, 7
	l.RecvCount["F1"], l.RecvCount["F2"] = 9, 4
	l.ChannelState["F2"] = []*messaging.Message{app("F2", "L", 5), app("F2", "L", 6), app("F2", "L", 7)}
	return []*messaging.SnapshotRecord{s, f1, f2, l}
}

func TestCheckS1AcceptsConsistentSnapshot(t *testing.T) {
	snaps := consistent()
	if err := CheckS1(pipeline.Nodes, snaps); err != nil {
		t.Fatal(err)
	}
	if n := InTransit(snaps, "F2", "L"); n != 3 {
		t.Fatalf("InTransit F2->L = %d, want 3", n)
	}
}

func TestCheckS1RejectsInconsistentSnapshots(t *testing.T) {
	cases := []struct {
		name    string
		break_  func(s []*messaging.SnapshotRecord)
		wantErr string
	}{
		{"message lost: in transit but not recorded",
			func(s []*messaging.SnapshotRecord) { s[3].ChannelState["F2"] = s[3].ChannelState["F2"][:2] },
			"channel state has 2"},
		{"message counted twice: received and in channel state",
			func(s []*messaging.SnapshotRecord) { s[3].RecvCount["F2"] = 5 },
			"channel state has 3"},
		{"received before it was sent (orphan)",
			func(s []*messaging.SnapshotRecord) { s[3].RecvCount["F1"] = 10 },
			"was not sent before the snapshot"},
		{"wrong message in channel state",
			func(s []*messaging.SnapshotRecord) { s[3].ChannelState["F2"][1] = app("F2", "L", 9) },
			"has seq 9, want 6"},
		{"marker recorded as channel state",
			func(s []*messaging.SnapshotRecord) {
				s[1].ChannelState["S"][0] = messaging.NewMarker("S", "F1", 3)
			},
			"non-application message"},
		{"message on the wrong channel",
			func(s []*messaging.SnapshotRecord) { s[1].ChannelState["S"][0] = app("F2", "F1", 10) },
			"channel state holds"},
		{"parts from different snapshots",
			func(s []*messaging.SnapshotRecord) { s[2].SnapshotID = 4 },
			"F2's part is snapshot 4"},
		{"channel state from unknown node",
			func(s []*messaging.SnapshotRecord) { s[3].ChannelState["X"] = []*messaging.Message{app("X", "L", 1)} },
			"unknown node X"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			snaps := consistent()
			c.break_(snaps)
			err := CheckS1(pipeline.Nodes, snaps)
			if err == nil {
				t.Fatal("inconsistent snapshot accepted")
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("error %q does not mention %q", err, c.wantErr)
			}
		})
	}
}

func TestCheckS1MissingNode(t *testing.T) {
	snaps := consistent()[:3]
	if err := CheckS1(pipeline.Nodes, snaps); err == nil || !strings.Contains(err.Error(), "no part from L") {
		t.Fatalf("missing L: err=%v", err)
	}
	if err := CheckS1(pipeline.Nodes, nil); err == nil {
		t.Fatal("empty snapshot accepted")
	}
}
