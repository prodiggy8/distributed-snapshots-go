// Package cluster is the config every process shares: one cluster.json, written
// by the harness or the demo and read by p3 at startup. It is separate from
// pipeline because it describes where processes run and how fast the protocol
// moves, not what the app does; the binary, the harness and the demo all use it.
package cluster

import (
	"time"

	"p3/messaging"
	"p3/pipeline"
)

// Config is the whole cluster's config: one json file read by every process
// (p3 -id X) and written by the harness.
type Config struct {
	Dir   string                      // each process uses Dir/<id>
	Addrs map[messaging.NodeID]string // listen address of every process
	// this is a proxy to delay the traffic between two processes, so the harness can simulate network partitions
	Via    map[messaging.NodeID]map[messaging.NodeID]string // Via[a][b]: address a dials for b (a proxy)
	Params pipeline.Params

	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
}

// Peers is the address id dials for every other process.
func (c Config) Peers(id messaging.NodeID) map[messaging.NodeID]string {
	peers := map[messaging.NodeID]string{}
	for p, a := range c.Addrs {
		if p != id {
			peers[p] = a
		}
	}
	for p, a := range c.Via[id] {
		peers[p] = a
	}
	return peers
}
