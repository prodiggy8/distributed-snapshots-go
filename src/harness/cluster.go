package harness

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"p3/coordinator"
	"p3/messaging"
	"p3/pipeline"
)

type ClusterConfig struct {
	Dir      string // configs, logs, node data
	NodeBin  string
	CoordBin string

	Params     pipeline.Params
	SourceRate float64

	SnapshotInterval  time.Duration
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	AutoRollback      bool
}

type channel struct{ from, to messaging.NodeID }

// Cluster runs every node and the coordinator as processes. each directed
// channel a->b goes through its own proxy, which a dials instead of b.
type Cluster struct {
	cfg     ClusterConfig
	addrs   map[messaging.NodeID]string // real listen addresses
	procs   map[messaging.NodeID]*Proc
	proxies map[channel]*Proxy
}

// NewCluster writes configs and starts proxies; Start launches processes.
func NewCluster(cfg ClusterConfig) (*Cluster, error) {
	if err := cfg.Params.Validate(); err != nil {
		return nil, err
	}
	c := &Cluster{
		cfg:     cfg,
		addrs:   map[messaging.NodeID]string{},
		procs:   map[messaging.NodeID]*Proc{},
		proxies: map[channel]*Proxy{},
	}
	all := append([]messaging.NodeID{pipeline.CoordID}, pipeline.Nodes...)
	for _, id := range all {
		// keep it bound until all ports are picked, or the os can hand it out twice
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer ln.Close()
		c.addrs[id] = ln.Addr().String()
	}
	for _, a := range all {
		for _, b := range all {
			if a == b {
				continue
			}
			p, err := NewProxy("127.0.0.1:0", c.addrs[b])
			if err != nil {
				c.Close()
				return nil, err
			}
			c.proxies[channel{a, b}] = p
		}
	}

	coordDir := c.Dir(pipeline.CoordID)
	cc := coordinator.FileConfig{
		ID:                pipeline.CoordID,
		ListenAddr:        c.addrs[pipeline.CoordID],
		Nodes:             map[messaging.NodeID]string{},
		Initiator:         pipeline.Source,
		Dir:               coordDir,
		SnapshotInterval:  cfg.SnapshotInterval,
		SnapshotTimeout:   cfg.SnapshotTimeout,
		HeartbeatInterval: cfg.HeartbeatInterval,
		HeartbeatTimeout:  cfg.HeartbeatTimeout,
		AutoRollback:      cfg.AutoRollback,
	}
	for _, n := range pipeline.Nodes {
		cc.Nodes[n] = c.proxies[channel{pipeline.CoordID, n}].Addr()
	}
	coordCfg := filepath.Join(cfg.Dir, "coord.json")
	if err := pipeline.WriteJSON(coordCfg, cc); err != nil {
		c.Close()
		return nil, err
	}
	c.procs[pipeline.CoordID] = &Proc{
		Name: string(pipeline.CoordID), Path: cfg.CoordBin,
		Args: []string{"-config", coordCfg}, LogPath: filepath.Join(cfg.Dir, "coord.log"),
	}

	for _, n := range pipeline.Nodes {
		nc := pipeline.NodeConfig{
			ID:                n,
			ListenAddr:        c.addrs[n],
			Peers:             map[messaging.NodeID]string{},
			Coord:             pipeline.CoordID,
			Dir:               c.Dir(n),
			HeartbeatInterval: cfg.HeartbeatInterval,
			Params:            cfg.Params,
		}
		if n == pipeline.Source {
			nc.SourceRate = cfg.SourceRate
		}
		for _, peer := range all {
			if peer != n {
				nc.Peers[peer] = c.proxies[channel{n, peer}].Addr()
			}
		}
		path := filepath.Join(cfg.Dir, string(n)+".json")
		if err := pipeline.WriteJSON(path, nc); err != nil {
			c.Close()
			return nil, err
		}
		c.procs[n] = &Proc{
			Name: string(n), Path: cfg.NodeBin,
			Args: []string{"-config", path}, LogPath: filepath.Join(cfg.Dir, string(n)+".log"),
		}
	}
	return c, nil
}

func (c *Cluster) Dir(id messaging.NodeID) string { return filepath.Join(c.cfg.Dir, string(id)) }

func (c *Cluster) Proc(id messaging.NodeID) *Proc { return c.procs[id] }

func (c *Cluster) Proxy(from, to messaging.NodeID) *Proxy { return c.proxies[channel{from, to}] }

// SetDelay covers both from dialing to and to dialing from.
func (c *Cluster) SetDelay(from, to messaging.NodeID, d time.Duration) {
	c.Proxy(from, to).SetDelay(d)
	c.Proxy(to, from).SetReverseDelay(d)
}

func (c *Cluster) Start() error {
	if err := c.procs[pipeline.CoordID].Start(); err != nil {
		return err
	}
	for _, n := range pipeline.Nodes {
		if err := c.procs[n].Start(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) Close() {
	for _, p := range c.procs {
		p.Stop(time.Second)
	}
	for _, p := range c.proxies {
		p.Close()
	}
}

func (c *Cluster) CoordState() (coordinator.State, error) {
	return coordinator.LoadState(c.Dir(pipeline.CoordID))
}

// LedgerResult returns fs.ErrNotExist until the ledger is done.
func (c *Cluster) LedgerResult() (pipeline.LedgerState, error) {
	var st pipeline.LedgerState
	err := pipeline.ReadJSON(filepath.Join(c.Dir(pipeline.Ledger), pipeline.ResultFile), &st)
	return st, err
}

// WaitLedgerDone fails early if a process exits on its own.
func (c *Cluster) WaitLedgerDone(timeout time.Duration) (pipeline.LedgerState, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := c.LedgerResult()
		if err == nil {
			return st, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return st, err
		}
		for id, p := range c.procs {
			if p.Starts() > 0 && !p.Running() {
				return st, fmt.Errorf("harness: %s exited: %v (see %s)", id, p.ExitErr(), p.LogPath)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return pipeline.LedgerState{}, fmt.Errorf("harness: ledger not done after %v", timeout)
}

type CoordEvent struct {
	Time time.Time
	Text string // e.g. "CrashDetected node=F2 snap=0 epoch=0"
}

// CoordEvents parses EVENT lines from the coordinator log (all runs).
func (c *Cluster) CoordEvents() ([]CoordEvent, error) {
	b, err := os.ReadFile(c.procs[pipeline.CoordID].LogPath)
	if err != nil {
		return nil, err
	}
	var out []CoordEvent
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.SplitN(line, " ", 3)
		if len(f) != 3 || f[0] != "EVENT" {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, f[1])
		if err != nil {
			continue
		}
		out = append(out, CoordEvent{Time: t, Text: f[2]})
	}
	return out, nil
}

func (c *Cluster) WaitCoordEvent(prefix string, since time.Time, timeout time.Duration) (CoordEvent, error) {
	deadline := time.Now().Add(timeout)
	for {
		evs, _ := c.CoordEvents()
		for _, e := range evs {
			if !e.Time.Before(since) && strings.HasPrefix(e.Text, prefix) {
				return e, nil
			}
		}
		if time.Now().After(deadline) {
			return CoordEvent{}, fmt.Errorf("harness: no coordinator event %q after %v", prefix, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// LoadGlobalSnapshot: ok is false if some node has no part (e.g. abandoned).
func (c *Cluster) LoadGlobalSnapshot(id uint64) (snaps []*LocalSnapshot, ok bool, err error) {
	for _, n := range pipeline.Nodes {
		s, err := LoadSnapshot(c.Dir(n), n, id)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		snaps = append(snaps, s)
	}
	return snaps, true, nil
}
