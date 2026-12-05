package messaging

import (
	"strconv"
	"testing"
	"time"
)

// TestInOrderDelivery checks B receives A's 1000 messages in order, seq 1 to 1000.
func TestInOrderDelivery(t *testing.T) {
	addrs := map[NodeID]string{
		"A": "localhost:19001",
		"B": "localhost:19002",
	}

	// start both nodes at the same time
	bReady := make(chan *Node)
	go func() {
		b, err := NewNode("B", addrs["B"], addrs, nil, Config{})
		if err != nil {
			t.Errorf("start B: %v", err)
		}
		bReady <- b
	}()

	a, err := NewNode("A", addrs["A"], addrs, nil, Config{})
	if err != nil {
		t.Fatalf("start A: %v", err)
	}
	defer a.Close()
	b := <-bReady
	if b == nil {
		t.Fatal("B failed to start")
	}
	defer b.Close()

	// A sends payloads "0" to "999"
	const n = 1000
	for i := 0; i < n; i++ {
		if err := a.Send("B", []byte(strconv.Itoa(i))); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	// B checks each is from A, in order, with consecutive seqs from 1
	for i := 0; i < n; i++ {
		m := b.RecvMessage() // RecvMessage exposes Seq
		if m.From != "A" {
			t.Fatalf("msg %d: from %s, want A", i, m.From)
		}
		if string(m.Payload) != strconv.Itoa(i) {
			t.Fatalf("msg %d: payload %s, want %d (out of order)", i, m.Payload, i)
		}
		if m.Seq != uint64(i+1) {
			t.Fatalf("msg %d: seq %d, want %d", i, m.Seq, i+1)
		}
	}
}

// TestReconnectAfterPeerRestart checks A's sends reach B after it restarts on
// the same address.
func TestReconnectAfterPeerRestart(t *testing.T) {
	addrs := map[NodeID]string{"A": "localhost:19501", "B": "localhost:19502"}

	// start A and B at the same time; each dials the other
	bCh := make(chan *Node)
	go func() {
		b, err := NewNode("B", addrs["B"], addrs, nil, Config{})
		if err != nil {
			t.Errorf("start B: %v", err)
		}
		bCh <- b
	}()
	a, err := NewNode("A", addrs["A"], addrs, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	oldB := <-bCh
	if oldB == nil {
		t.Fatal("B failed to start")
	}

	// old B must accept A's connection before it crashes: one left in its listen
	// queue isn't closed by Close, so A's writes never fail and A never redials
	if err := a.Send("B", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	oldB.RecvMessage()

	// B crashes
	oldB.Close()

	// a new B starts on the same address
	newB, err := NewNode("B", addrs["B"], addrs, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer newB.Close()

	// A keeps sending until the new B receives one
	got := make(chan *Message, 1)
	go func() { got <- newB.RecvMessage() }()

	deadline := time.After(3 * time.Second)
	for {
		a.Send("B", []byte("x"))
		select {
		case m := <-got:
			t.Logf("new B received %v", m)
			return
		case <-deadline:
			t.Fatal("A never reached the restarted B")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// TestEpochFilter checks a node in epoch 1 drops epoch 0, holds epoch 2 and
// delivers epoch 1.
func TestEpochFilter(t *testing.T) {
	n := &Node{id: "L", epoch: 1, inbox: make(chan *Message, 10), recvSeq: make(map[NodeID]uint64)}
	old := &Message{Type: MsgApp, From: "F2", Epoch: 0, Payload: []byte("old")}
	newer := &Message{Type: MsgApp, From: "F2", Epoch: 2, Payload: []byte("newer")}
	cur := &Message{Type: MsgApp, From: "F2", Epoch: 1, Payload: []byte("cur")}
	n.inbox <- old
	n.inbox <- newer
	n.inbox <- cur

	_, data := n.Recv()
	if string(data) != "cur" {
		t.Fatalf("Recv returned %q, want \"cur\"", data)
	}
	if len(n.held) != 1 || n.held[0] != newer {
		t.Fatalf("held = %v, want only the epoch-2 message", n.held)
	}
	if n.recvSeq["F2"] != 1 {
		t.Fatalf("recvSeq[F2] = %d, want 1 (dropped and held messages are not counted)", n.recvSeq["F2"])
	}
}
