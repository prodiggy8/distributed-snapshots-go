package messaging

import (
	"encoding/binary"
	"encoding/gob"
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
			sent := recs[p].Sent[q]
			recv := recs[q].Received[p]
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

// TestSendOnlyInitiator: the initiator A only calls Send (never Recv or Poll), like the
// pipeline's source S. Send must still handle the start message and markers, so the
// snapshot completes while A keeps sending, and channel A->B passes the S1 check.
func TestSendOnlyInitiator(t *testing.T) {
	dir := t.TempDir()
	addrs := map[NodeID]string{
		"coord": "localhost:19400",
		"A":     "localhost:19401",
		"B":     "localhost:19402",
	}
	cfg := Config{CoordID: "coord", SnapshotDir: dir}
	apps := map[NodeID]*counterApp{"A": {}, "B": {}}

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
	for _, n := range nodes {
		defer n.Close()
	}

	stop := make(chan struct{})
	defer close(stop)

	// A: only Send, no Poll.
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			nodes["A"].Send("B", []byte("x"))
			time.Sleep(time.Millisecond)
		}
	}()
	// B: keeps calling Recv.
	go func() {
		for {
			nodes["B"].Recv()
			apps["B"].count++
		}
	}()

	time.Sleep(20 * time.Millisecond)
	coord := nodes["coord"]
	if err := coord.SendMessage(NewSnapshotStart("coord", "A", 1)); err != nil {
		t.Fatal(err)
	}

	done := map[NodeID]bool{}
	timeout := time.After(5 * time.Second)
	for len(done) < 2 {
		select {
		case m := <-coord.inbox:
			if m.Type == MsgSnapshotDone && m.SnapshotID == 1 {
				done[m.From] = true
			}
		case <-timeout:
			t.Fatalf("snapshot did not complete while A only calls Send, done=%v", done)
		}
	}

	a, err := LoadSnapshot(dir, 1, "A")
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadSnapshot(dir, 1, "B")
	if err != nil {
		t.Fatal(err)
	}
	sent, recv, got := a.Sent["B"], b.Received["A"], b.ChannelState["A"]
	if recv > sent || uint64(len(got)) != sent-recv {
		t.Fatalf("A->B: sent=%d recv=%d recorded=%d", sent, recv, len(got))
	}
	t.Logf("A->B: sent=%d recv=%d recorded=%d", sent, recv, len(got))
}

// TestMarkerSnapshotID: markers are matched to snapshots by SnapshotID.
// No network: the node has no connections, so its marker sends just fail and are logged.
func TestMarkerSnapshotID(t *testing.T) {
	dir := t.TempDir()
	n := &Node{
		id:       "B",
		app:      &counterApp{},
		cfg:      Config{SnapshotDir: dir},
		appPeers: []NodeID{"A", "C"},
		encoders: make(map[NodeID]*gob.Encoder),
		sendSeq:  make(map[NodeID]uint64),
		recvSeq:  make(map[NodeID]uint64),
	}
	inProgress := func(want uint64) {
		t.Helper()
		if n.snap == nil {
			t.Fatalf("no snapshot in progress, want %d", want)
		}
		if n.snap.rec.SnapshotID != want {
			t.Fatalf("snapshot %d in progress, want %d", n.snap.rec.SnapshotID, want)
		}
	}

	// First marker of snapshot 2 (from A): start it, wait for C's marker.
	n.handleControl(NewMarker("A", "B", 2))
	inProgress(2)

	// A marker of older snapshot 1 from C must not count toward snapshot 2.
	n.handleControl(NewMarker("C", "B", 1))
	inProgress(2)

	// C's marker of snapshot 2 finishes it.
	n.handleControl(NewMarker("C", "B", 2))
	if n.snap != nil {
		t.Fatal("snapshot 2 should be finished")
	}
	if _, err := LoadSnapshot(dir, 2, "B"); err != nil {
		t.Fatalf("snapshot 2 not on disk: %v", err)
	}

	// A late duplicate marker of snapshot 2 must not start it again.
	n.handleControl(NewMarker("A", "B", 2))
	if n.snap != nil {
		t.Fatal("duplicate marker started a snapshot")
	}

	// Snapshot 3 starts, then snapshot 4 arrives before 3 finishes (3 was abandoned):
	// drop 3 and start 4.
	n.handleControl(NewMarker("A", "B", 3))
	inProgress(3)
	n.handleControl(NewMarker("C", "B", 4))
	inProgress(4)
	if n.snap.recording["C"] || !n.snap.recording["A"] {
		t.Fatalf("snapshot 4 should record only channel A->B, got %v", n.snap.recording)
	}
	if _, err := LoadSnapshot(dir, 3, "B"); err == nil {
		t.Fatal("dropped snapshot 3 was written to disk")
	}
}
