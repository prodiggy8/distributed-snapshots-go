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
	for _, n := range nodes {
		defer n.Close()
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

// TestSendOnlyInitiator: the initiator A never calls Recv, like the pipeline's source S.
// It calls Poll between sends, so the snapshot still completes while A keeps sending,
// and channel A->B passes the S1 check.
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

	// A: Send, then Poll between sends.
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			nodes["A"].Send("B", []byte("x"))
			nodes["A"].Poll()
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
		out:      make(map[NodeID]*peerConn),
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

// TestRollback: L rolls back to snapshot 1 (spec S4). It must restore its state and counts,
// enter epoch 1, replay F2->L's recorded message before anything else, then release held
// messages of epoch 1, drop older ones, and keep newer ones held.
func TestRollback(t *testing.T) {
	dir := t.TempDir()
	app := &counterApp{}

	// Snapshot 1 on disk: L had counted 5 messages, received 1 from F1 and 0 from F2,
	// sent 3 to X, and T2 (seq 1) was in flight on F2->L.
	saved := &counterApp{count: 5}
	t2 := &Message{Type: MsgApp, From: "F2", To: "L", Seq: 1, Epoch: 0, Payload: []byte("T2")}
	if err := writeSnapshot(dir, &SnapshotRecord{
		SnapshotID:   1,
		Node:         "L",
		State:        saved.GetState(),
		ChannelState: map[NodeID][]*Message{"F2": {t2}},
		Sent:         map[NodeID]uint64{"X": 3},
		Received:     map[NodeID]uint64{"F1": 1, "F2": 0},
	}); err != nil {
		t.Fatal(err)
	}

	n := &Node{
		id:      "L",
		app:     app,
		cfg:     Config{SnapshotDir: dir},
		out:     map[NodeID]*peerConn{"X": {seq: 9}}, // Before rollback L had sent 9 to X.
		inbox:   make(chan *Message, 10),
		recvSeq: map[NodeID]uint64{"F1": 7, "F2": 6},
	}
	// Held before the rollback: one from the epoch L is rolling back into, one older, one newer.
	t7 := &Message{Type: MsgApp, From: "F2", To: "L", Seq: 2, Epoch: 1, Payload: []byte("T7")}
	oldHeld := &Message{Type: MsgApp, From: "F1", To: "L", Epoch: 0, Payload: []byte("old")}
	newer := &Message{Type: MsgApp, From: "F1", To: "L", Epoch: 2, Payload: []byte("newer")}
	n.held = []*Message{t7, oldHeld, newer}

	// Inbox: the rollback, then a new epoch-1 message from F1.
	n.inbox <- &Message{Type: MsgRollback, From: "coord", To: "L", SnapshotID: 1, Epoch: 1}
	n.inbox <- &Message{Type: MsgApp, From: "F1", To: "L", Seq: 2, Epoch: 1, Payload: []byte("F1-new")}

	// Order: recorded in-flight T2, then held T7, then the inbox.
	for _, want := range []string{"T2", "T7", "F1-new"} {
		_, data, _ := n.Recv()
		if string(data) != want {
			t.Fatalf("Recv returned %q, want %q", data, want)
		}
	}

	if app.count != 5 {
		t.Errorf("app count = %d, want 5 (restored from the snapshot)", app.count)
	}
	if n.currentEpoch() != 1 {
		t.Errorf("epoch = %d, want 1", n.currentEpoch())
	}
	if n.out["X"].seq != 3 {
		t.Errorf("sent to X = %d, want 3 (restored)", n.out["X"].seq)
	}
	// Restored to F1:1, F2:0, then T2, T7 (F2) and F1-new (F1) were delivered.
	if n.recvSeq["F1"] != 2 || n.recvSeq["F2"] != 2 {
		t.Errorf("recvSeq = %v, want F1:2 F2:2", n.recvSeq)
	}
	if len(n.held) != 1 || n.held[0] != newer {
		t.Errorf("held = %v, want only the epoch-2 message", n.held)
	}
}
