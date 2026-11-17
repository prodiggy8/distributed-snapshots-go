package messaging

import (
	"testing"
	"time"
)

// BenchmarkSnapshotLatency measures how long it takes from the coordinator starting a snapshot
// until the single initiator node has written its own snapshot to disk and replied "done".
// This is the starting point for the "snapshot duration" metric in the proposal; a fuller version
// (multiple nodes, different loads) is left for the final.
func BenchmarkSnapshotLatency(b *testing.B) {
	dir := b.TempDir()
	addrs := map[NodeID]string{
		"coord": "localhost:19300",
		"A":     "localhost:19301",
	}
	cfg := Config{CoordID: "coord", SnapshotDir: dir}
	app := &counterApp{}

	// Both nodes must start at the same time: NewNode retries connecting to the peer
	// for up to 10 seconds, so starting them one after the other would fail.
	type result struct {
		n   *Node
		err error
	}
	aCh := make(chan result)
	go func() {
		n, err := NewNode("A", addrs["A"], addrs, app, cfg)
		aCh <- result{n, err}
	}()
	coord, err := NewNode("coord", addrs["coord"], addrs, nil, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer coord.Close() // Go runs a benchmark function several times; free the ports for the next run.
	r := <-aCh
	if r.err != nil {
		b.Fatal(r.err)
	}
	a := r.n
	defer a.Close()

	// A only handles control messages (snapshot start) inside Recv/Poll, so it needs a goroutine calling Recv.
	go func() {
		for {
			a.Recv()
		}
	}()

	b.ResetTimer() // Connection setup time is not measured; timing starts here.
	var total time.Duration
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if err := coord.SendMessage(NewSnapshotStart("coord", "A", uint64(i+1))); err != nil {
			b.Fatal(err)
		}
		coord.RecvMessage() // Wait for this node's SnapshotDone.
		total += time.Since(start)
	}
	b.ReportMetric(float64(total.Microseconds())/float64(b.N), "us/snapshot")
}
