// Package coordinator starts snapshots, detects crashes and restarts, and rolls
// every node back to the latest complete snapshot. The harness reads its log.
package coordinator

import (
	"encoding/binary"
	"encoding/json"
	"log"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"time"

	"p3/messaging"
)

type Config struct {
	ID                messaging.NodeID
	Dir               string
	Nodes             []messaging.NodeID
	Initiator         messaging.NodeID // we'll tell this node to start snapshot on schedule
	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
}

type State struct {
	Epoch          uint64
	LatestComplete uint64
	LastStarted    uint64                      // highest snapshot ever started, so to not repeat ids
	Started        map[messaging.NodeID]uint64 // otherwise blind to crashes while coordinator is down
}

type coord struct {
	cfg  Config
	node *messaging.Node

	mu         sync.Mutex
	st         State
	lastSeen   map[messaging.NodeID]time.Time
	crashed    map[messaging.NodeID]bool
	started    map[messaging.NodeID]uint64 // process start time from heartbeats
	epochOf    map[messaging.NodeID]uint64 // epoch from heartbeats
	needRoll   bool                        // a crash or restart since the last rollback
	rolling    bool                        // some node hasn't reached the current epoch yet
	snap       uint64                      // in-progress snapshot id, 0 if none
	snapStart  time.Time
	done       map[messaging.NodeID]bool
	lastSnapAt time.Time
}

// Run never returns.
func Run(node *messaging.Node, cfg Config) {
	st, err := LoadState(cfg.Dir)
	if err != nil {
		log.Fatal(err)
	}
	now := time.Now()
	c := &coord{cfg: cfg, node: node, st: st, lastSeen: map[messaging.NodeID]time.Time{},
		crashed: map[messaging.NodeID]bool{}, started: map[messaging.NodeID]uint64{},
		epochOf: map[messaging.NodeID]uint64{}, lastSnapAt: now}
	maps.Copy(c.started, st.Started)
	node.SetEpoch(st.Epoch) // so our messages carry the current epoch
	for _, id := range cfg.Nodes {
		c.lastSeen[id] = now // a full timeout to send the first heartbeat
	}
	log.Printf("started, epoch %d, latest snapshot %d", st.Epoch, st.LatestComplete)
	go c.recvLoop()
	for now := range time.Tick(cfg.HeartbeatInterval) {
		c.mu.Lock()
		c.tick(now)
		c.mu.Unlock()
	}
}

func (c *coord) recvLoop() {
	for {
		m := c.node.RecvMessage()
		c.mu.Lock()
		switch m.Type {
		case messaging.MsgHeartbeat:
			c.onHeartbeat(m)
		case messaging.MsgSnapshotDone:
			c.onDone(m)
		}
		c.mu.Unlock()
	}
}

func (c *coord) onHeartbeat(m *messaging.Message) {
	c.lastSeen[m.From] = time.Now()
	c.epochOf[m.From] = m.Epoch
	if c.crashed[m.From] {
		delete(c.crashed, m.From)
		log.Printf("recovered %s", m.From)
	}

	if len(m.Payload) == 8 {
		start := binary.BigEndian.Uint64(m.Payload)
		old, known := c.started[m.From]
		if known && old != start {
			// restarted faster than the timeout, or while we were down: its state is gone all the same
			log.Printf("restart %s", m.From)
			c.needRoll = true

			// rollback stops snapshot in progress
			c.abandon()
		}
		c.started[m.From] = start
		if !known {
			st := c.st
			st.Started = maps.Clone(c.started)
			c.save(st)
		}
	}
}

func (c *coord) onDone(m *messaging.Message) {
	if m.SnapshotID != c.snap || m.Epoch != c.st.Epoch {
		return // abandoned snapshot or old epoch
	}
	c.done[m.From] = true
	// wait until every node is done
	if len(c.done) < len(c.cfg.Nodes) {
		return
	}
	st := c.st
	st.LatestComplete = c.snap
	if c.save(st) {
		log.Printf("snapshot %d complete", c.snap)
		c.snap = 0
	}
}

// tick detects crashes, rolls back and starts snapshots. A node that stops
// is caught within timeout plus one interval.
func (c *coord) tick(now time.Time) {
	for _, id := range c.cfg.Nodes {
		if !c.crashed[id] && now.Sub(c.lastSeen[id]) > c.cfg.HeartbeatTimeout {
			c.crashed[id] = true
			c.needRoll = true
			log.Printf("crash %s", id)
			c.abandon()
		}
	}
	if c.snap != 0 && now.Sub(c.snapStart) > c.cfg.SnapshotTimeout {
		c.abandon()
	}
	if len(c.crashed) > 0 {
		return // roll back once every crashed node is back, or it would miss messages
	}
	if c.needRoll {
		c.rollback()
	}
	// if any condition below, don't start snapshot
	if c.rollForward() || len(c.epochOf) < len(c.cfg.Nodes) ||
		c.snap != 0 || now.Sub(c.lastSnapAt) < c.cfg.SnapshotInterval {
		return
	}
	st := c.st
	st.LastStarted = max(st.LastStarted, st.LatestComplete) + 1
	if !c.save(st) {
		return
	}
	id := st.LastStarted
	c.snap, c.snapStart, c.lastSnapAt, c.done = id, now, now, map[messaging.NodeID]bool{}
	log.Printf("snapshot %d started", id)
	// off the tick goroutine so a blocked send can't delay crash detection
	go c.node.SendMessage(messaging.NewSnapshotStart(c.cfg.ID, c.cfg.Initiator, id))
}

// rollback moves to a new epoch, saved first, targeting the latest complete
// snapshot, which can't change since no snapshot completes during a rollback.
func (c *coord) rollback() {
	st := c.st
	st.Epoch++
	st.Started = maps.Clone(c.started) // the restarts this rollback handles
	if !c.save(st) {
		return
	}
	c.node.SetEpoch(st.Epoch)
	c.needRoll, c.rolling = false, true
	c.abandon()
	log.Printf("rollback to snapshot %d, epoch %d", st.LatestComplete, st.Epoch)
}

// rollForward resends the rollback to nodes behind in epoch and reports
// whether any is left.
func (c *coord) rollForward() bool {
	behind := false
	for id, e := range c.epochOf {
		if e < c.st.Epoch {
			behind = true
			go c.node.SendMessage(messaging.NewRollback(c.cfg.ID, id, c.st.LatestComplete))
		}
	}
	if behind {
		c.rolling = true
	} else if c.rolling {
		c.rolling = false
		log.Printf("rollback complete, epoch %d", c.st.Epoch)
	}
	return behind
}

func (c *coord) abandon() {
	if c.snap != 0 {
		log.Printf("snapshot %d abandoned (%d/%d done)", c.snap, len(c.done), len(c.cfg.Nodes))
		c.snap = 0
	}
}

func (c *coord) save(st State) bool {
	b, _ := json.Marshal(st)
	if err := messaging.WriteFileAtomic(filepath.Join(c.cfg.Dir, "state.json"), b); err != nil {
		log.Printf("save state: %v", err)
		return false
	}
	c.st = st
	return true
}

// LoadState returns the zero State if nothing was saved yet.
func LoadState(dir string) (State, error) {
	var st State
	b, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if os.IsNotExist(err) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(b, &st)
}
