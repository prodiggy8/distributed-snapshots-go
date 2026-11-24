// package coordinator starts snapshots, records completions and detects
// crashes from heartbeats. it logs one line per event ("crash F2",
// "snapshot 3 complete"), which the harness reads.
package coordinator

import (
	"encoding/json"
	"log"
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
	Initiator         messaging.NodeID
	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration // also the check period
	HeartbeatTimeout  time.Duration
}

// State is saved to disk before the coordinator acts on it.
type State struct {
	Epoch          uint64
	LatestComplete uint64 // writing this is the completion record (S2)
	LastStarted    uint64 // so ids never repeat across restarts
}

type coord struct {
	cfg  Config
	node *messaging.Node

	mu         sync.Mutex
	st         State
	lastSeen   map[messaging.NodeID]time.Time
	crashed    map[messaging.NodeID]bool
	snap       uint64 // in-progress snapshot, 0 if none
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
		crashed: map[messaging.NodeID]bool{}, lastSnapAt: now}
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
			c.lastSeen[m.From] = time.Now()
			if c.crashed[m.From] {
				delete(c.crashed, m.From)
				log.Printf("recovered %s", m.From)
			}
		case messaging.MsgSnapshotDone:
			c.onDone(m)
		}
		c.mu.Unlock()
	}
}

func (c *coord) onDone(m *messaging.Message) {
	if m.SnapshotID != c.snap || m.Epoch != c.st.Epoch {
		return // abandoned snapshot or old epoch
	}
	c.done[m.From] = true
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

// a node that stops at t is caught at the first tick after t+timeout,
// i.e. within timeout + one interval (S5).
func (c *coord) tick(now time.Time) {
	for _, id := range c.cfg.Nodes {
		if !c.crashed[id] && now.Sub(c.lastSeen[id]) > c.cfg.HeartbeatTimeout {
			c.crashed[id] = true
			log.Printf("crash %s", id)
			c.abandon()
		}
	}
	if c.snap != 0 && now.Sub(c.snapStart) > c.cfg.SnapshotTimeout {
		c.abandon()
	}
	if c.snap != 0 || len(c.crashed) > 0 || now.Sub(c.lastSnapAt) < c.cfg.SnapshotInterval {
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

func (c *coord) abandon() {
	if c.snap != 0 {
		log.Printf("snapshot %d abandoned (%d/%d done)", c.snap, len(c.done), len(c.cfg.Nodes))
		c.snap = 0
	}
}

func (c *coord) save(st State) bool {
	b, _ := json.Marshal(st)
	if err := writeAtomic(filepath.Join(c.cfg.Dir, "state.json"), b); err != nil {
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

// write tmp, fsync, rename, fsync dir
func writeAtomic(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
