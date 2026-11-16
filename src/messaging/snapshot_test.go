package messaging

import (
	"encoding/binary"
	"testing"
	"time"
)

// counterApp is the simplest application: its state is "how many messages have been received".
type counterApp struct{ count uint64 }

func (a *counterApp) GetState() []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, a.count)
	return b
}
func (a *counterApp) RestoreState(b []byte) { a.count = binary.BigEndian.Uint64(b) }

// TestSnapshotConsistentCut: A keeps sending messages to B and C. After taking one snapshot,
// check that each channel's channel state matches the formula from lecture (S1).
func TestSnapshotConsistentCut(t *testing.T) {
	dir := t.TempDir()
	addrs := map[NodeID]string{
		"coord": "localhost:19200",
		"A":     "localhost:19201",
		"B":     "localhost:19202",
		"C":     "localhost:19203",
	}
	cfg := Config{CoordID: "coord", SnapshotDir: dir}
	apps := map[NodeID]*counterApp{"A": {}, "B": {}, "C": {}}

	type result struct {
		id  NodeID
		n   *Node
		err error
	}
	ch := make(chan result)
	for id := range addrs {
		go func(id NodeID) {
			var app App
			if a, ok := apps[id]; ok {
				app = a
			}
			n, err := NewNode(id, addrs[id], addrs, app, cfg)
			ch <- result{id, n, err}
		}(id)
	}
	nodes := make(map[NodeID]*Node)
	for range addrs {
		r := <-ch
		if r.err != nil {
			t.Fatalf("start %s: %v", r.id, r.err)
		}
		nodes[r.id] = r.n
	}

	stop := make(chan struct{})
	defer close(stop)

	// A: keeps sending to B and C, and like S, calls Poll once after each round of sends.
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			nodes["A"].Send("B", []byte("x"))
			nodes["A"].Send("C", []byte("x"))
			nodes["A"].Poll()
			time.Sleep(time.Millisecond)
		}
	}()
	// B, C: keep calling Recv and, like L, add 1 to the count for each message received.
	for _, id := range []NodeID{"B", "C"} {
		go func(id NodeID) {
			for {
				select {
				case <-stop:
					return
				default:
				}
				nodes[id].Recv()
				apps[id].count++
			}
		}(id)
	}

	time.Sleep(50 * time.Millisecond) // Let messages flow for a while first.

	coord := nodes["coord"]
	if err := coord.SendMessage(NewSnapshotStart("coord", "A", 1)); err != nil {
		t.Fatal(err)
	}

	// Wait for A, B, and C to all send back "done".
	done := map[NodeID]bool{}
	timeout := time.After(5 * time.Second)
	for len(done) < 3 {
		select {
		case m := <-coord.inbox:
			if m.Type == MsgSnapshotDone && m.SnapshotID == 1 {
				done[m.From] = true
			}
		case <-timeout:
			t.Fatalf("snapshot did not complete, done=%v", done)
		}
	}

	recs := map[NodeID]*SnapshotRecord{}
	for _, id := range []NodeID{"A", "B", "C"} {
		r, err := LoadSnapshot(dir, 1, id)
		if err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
		recs[id] = r
	}

	// S1: for each channel p->q, recorded count = (p's sent count at save time) - (q's received count at save time),
	// and the recorded sequence numbers are consecutive.
	for p := range recs {
		for q := range recs {
			if p == q {
				continue
			}
			sent := recs[p].SentCount[q]
			recv := recs[q].RecvCount[p]
			got := recs[q].ChannelState[p]
			if recv > sent {
				t.Errorf("%s->%s: received %d > sent %d", p, q, recv, sent)
				continue
			}
			if uint64(len(got)) != sent-recv {
				t.Errorf("%s->%s: recorded %d, want %d", p, q, len(got), sent-recv)
			}
			for i, m := range got {
				if m.Seq != recv+uint64(i)+1 {
					t.Errorf("%s->%s: record %d has seq %d, want %d", p, q, i, m.Seq, recv+uint64(i)+1)
				}
			}
			t.Logf("%s->%s: sent=%d recv=%d recorded=%d", p, q, sent, recv, len(got))
		}
	}
}
