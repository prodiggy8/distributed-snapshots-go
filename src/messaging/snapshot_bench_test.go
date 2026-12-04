package messaging

import (
	"fmt"
	"testing"
)

// BenchmarkSnapshotLatency measures the time from the coordinator starting a snapshot until
// every node has written its part and replied, for clusters of 2 to 32 nodes.
// Every node is connected to every other one, so markers grow with the square of the size.
func BenchmarkSnapshotLatency(b *testing.B) {
	for i, size := range []int{2, 4, 8, 16, 32} {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			benchSnapshot(b, size, 19700+i*40)
		})
	}
}

func benchSnapshot(b *testing.B, size, basePort int) {
	dir := b.TempDir()
	addrs := map[NodeID]string{"coord": fmt.Sprintf("localhost:%d", basePort)}
	var ids []NodeID
	for i := 0; i < size; i++ {
		id := NodeID(fmt.Sprintf("N%d", i))
		ids = append(ids, id)
		addrs[id] = fmt.Sprintf("localhost:%d", basePort+1+i)
	}
	cfg := Config{CoordID: "coord", SnapshotDir: dir}

	nodes := map[NodeID]*Node{}
	for id := range addrs {
		var app App
		if id != "coord" {
			app = &counterApp{}
		}
		n, err := NewNode(id, addrs[id], addrs, app, cfg)
		if err != nil {
			b.Fatal(err)
		}
		defer n.Close()
		nodes[id] = n
	}
	// Each node handles control messages only inside Recv.
	for _, id := range ids {
		go func(n *Node) {
			for {
				n.Recv()
			}
		}(nodes[id])
	}

	coord := nodes["coord"]
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		coord.SendMessage(NewSnapshotStart("coord", ids[0], uint64(i+1)))
		for done := 0; done < size; { // Wait for every node's SnapshotDone.
			if m := coord.RecvMessage(); m.Type == MsgSnapshotDone && m.SnapshotID == uint64(i+1) {
				done++
			}
		}
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N), "us/snapshot")
}
