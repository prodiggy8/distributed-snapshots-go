// Package cluster is the config every process reads from cluster.json: where
// processes run and the protocol timings, apart from what the app does.
package cluster

import (
	"time"

	"p3/messaging"
	"p3/pipeline"
)

// Config is the cluster.json written by the harness or the demo.
type Config struct {
	Dir    string                                           // each process uses Dir/<id>
	Addrs  map[messaging.NodeID]string                      // listen address of every process
	Via    map[messaging.NodeID]map[messaging.NodeID]string // Via[a][b]: delay proxy a dials for b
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
