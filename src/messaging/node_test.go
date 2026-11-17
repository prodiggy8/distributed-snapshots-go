package messaging

import (
	"strconv"
	"testing"
)

// TestInOrderDelivery: A sends 1000 messages to B; B must receive them in order with Seq 1 to 1000.
func TestInOrderDelivery(t *testing.T) {
	addrs := map[NodeID]string{
		"A": "localhost:19001",
		"B": "localhost:19002",
	}

	// A and B must start at the same time: if started one after the other,
	// A would retry connecting to B for 10 seconds and then fail.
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
	b := <-bReady
	if b == nil {
		t.Fatal("B failed to start")
	}

	// A sends 1000 messages with payloads "0" to "999".
	const n = 1000
	for i := 0; i < n; i++ {
		if err := a.Send("B", []byte(strconv.Itoa(i))); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	// B checks each one: from A, payloads in order, Seq consecutive starting at 1.
	for i := 0; i < n; i++ {
		m := b.RecvMessage() // RecvMessage exposes Seq.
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
