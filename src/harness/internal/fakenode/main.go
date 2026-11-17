// fakenode stands in for a node in harness tests: it sends heartbeats and
// passes markers along so snapshots complete, with no app state.
package main

import (
	"flag"
	"log"
	"net"
	"sync"
	"time"

	"p3/messaging"
	"p3/pipeline"
	"p3/wire"
)

type node struct {
	cfg pipeline.NodeConfig

	mu   sync.Mutex
	seen map[uint64]bool
}

// send dials per message so a restarted peer never gets a stale conn.
func (n *node) send(to messaging.NodeID, m *messaging.Message) {
	c, err := wire.Dial(n.cfg.Peers[to], time.Second)
	if err != nil {
		return
	}
	defer c.Close()
	c.Send(m, time.Second)
}

func (n *node) onSnapshot(id uint64) {
	n.mu.Lock()
	first := !n.seen[id]
	n.seen[id] = true
	n.mu.Unlock()
	if !first {
		return
	}
	for peer := range n.cfg.Peers {
		if peer != n.cfg.Coord {
			n.send(peer, messaging.NewMarker(n.cfg.ID, peer, id))
		}
	}
	n.send(n.cfg.Coord, messaging.NewSnapshotDone(n.cfg.ID, n.cfg.Coord, id))
}

func (n *node) serve(c *wire.Conn) {
	defer c.Close()
	for {
		m, err := c.Recv()
		if err != nil {
			return
		}
		switch m.Type {
		case messaging.MsgSnapshotStart, messaging.MsgMarker:
			n.onSnapshot(m.SnapshotID)
		}
	}
}

func main() {
	path := flag.String("config", "", "node config")
	flag.Parse()
	n := &node{seen: map[uint64]bool{}}
	if err := pipeline.ReadJSON(*path, &n.cfg); err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", n.cfg.ListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go n.serve(wire.New(c))
		}
	}()
	for {
		n.send(n.cfg.Coord, messaging.NewHeartbeat(n.cfg.ID, n.cfg.Coord))
		time.Sleep(n.cfg.HeartbeatInterval)
	}
}
