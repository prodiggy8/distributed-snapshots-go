package coordinator

import (
	"time"

	"p3/messaging"
)

// FileConfig is the json form of Config.
type FileConfig struct {
	ID         messaging.NodeID
	ListenAddr string
	Nodes      map[messaging.NodeID]string
	Initiator  messaging.NodeID
	Dir        string

	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	AutoRollback      bool
}

func (f FileConfig) Config() Config {
	return Config{
		ID:                f.ID,
		ListenAddr:        f.ListenAddr,
		Nodes:             f.Nodes,
		Initiator:         f.Initiator,
		Dir:               f.Dir,
		SnapshotInterval:  f.SnapshotInterval,
		SnapshotTimeout:   f.SnapshotTimeout,
		HeartbeatInterval: f.HeartbeatInterval,
		HeartbeatTimeout:  f.HeartbeatTimeout,
		AutoRollback:      f.AutoRollback,
	}
}
