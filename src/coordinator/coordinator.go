// package coordinator starts snapshots, records completions, detects crashes
// from heartbeats and starts rollbacks.
//
//	coord -> initiator  SnapshotStart{id}
//	node  -> coord      SnapshotDone{id}
//	node  -> coord      Heartbeat
//	coord -> all nodes  Rollback{id, epoch}
package coordinator

import (
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"sync"
	"time"

	"p3/messaging"
	"p3/wire"
)

type Config struct {
	ID         messaging.NodeID // default "coord"
	ListenAddr string
	Nodes      map[messaging.NodeID]string // address to dial for each node
	Initiator  messaging.NodeID
	Dir        string

	SnapshotInterval  time.Duration // 0 = no timer
	SnapshotTimeout   time.Duration
	HeartbeatInterval time.Duration // also the check period
	HeartbeatTimeout  time.Duration

	AutoRollback bool // off until nodes handle rollback

	OnEvent func(Event)                      `json:"-"` // called without locks held
	Logf    func(format string, args ...any) `json:"-"`
}

type EventKind int

const (
	EventSnapshotStarted EventKind = iota
	EventSnapshotComplete
	EventSnapshotAbandoned
	EventCrashDetected
	EventNodeRecovered
	EventRollback
)

func (k EventKind) String() string {
	switch k {
	case EventSnapshotStarted:
		return "SnapshotStarted"
	case EventSnapshotComplete:
		return "SnapshotComplete"
	case EventSnapshotAbandoned:
		return "SnapshotAbandoned"
	case EventCrashDetected:
		return "CrashDetected"
	case EventNodeRecovered:
		return "NodeRecovered"
	case EventRollback:
		return "Rollback"
	}
	return fmt.Sprintf("EventKind(%d)", int(k))
}

type Event struct {
	Kind       EventKind
	Node       messaging.NodeID // crash/recover only
	SnapshotID uint64
	Epoch      uint64
	Time       time.Time
}

func (e Event) String() string {
	return fmt.Sprintf("%s node=%s snap=%d epoch=%d", e.Kind, e.Node, e.SnapshotID, e.Epoch)
}

var (
	ErrSnapshotInProgress = errors.New("coordinator: snapshot already in progress")
	ErrNodeDown           = errors.New("coordinator: a node is down")
	ErrClosed             = errors.New("coordinator: closed")
)

type NodeStatus struct {
	ID       messaging.NodeID
	Alive    bool
	LastSeen time.Time
}

type pending struct {
	id      uint64
	started time.Time
	done    map[messaging.NodeID]bool
}

type Coordinator struct {
	cfg Config
	ln  net.Listener

	mu           sync.Mutex
	state        State
	lastSeen     map[messaging.NodeID]time.Time
	crashed      map[messaging.NodeID]bool
	inProgress   *pending
	lastSnapTime time.Time
	closed       bool
	inbound      map[*wire.Conn]bool

	connMu sync.Mutex
	conns  map[messaging.NodeID]*wire.Conn // outbound, dialed lazily

	quit chan struct{}
	wg   sync.WaitGroup
}

func Start(cfg Config) (*Coordinator, error) {
	if cfg.ID == "" {
		cfg.ID = "coord"
	}
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("coordinator: no nodes")
	}
	if _, ok := cfg.Nodes[cfg.Initiator]; !ok {
		return nil, fmt.Errorf("coordinator: initiator %q is not a node", cfg.Initiator)
	}
	if cfg.HeartbeatInterval <= 0 || cfg.HeartbeatTimeout <= 0 {
		return nil, errors.New("coordinator: heartbeat interval and timeout must be > 0")
	}
	if cfg.SnapshotTimeout <= 0 {
		cfg.SnapshotTimeout = 10 * cfg.HeartbeatTimeout
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	st, err := LoadState(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("coordinator: load state: %w", err)
	}
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	c := &Coordinator{
		cfg:          cfg,
		ln:           ln,
		state:        st,
		lastSeen:     make(map[messaging.NodeID]time.Time),
		crashed:      make(map[messaging.NodeID]bool),
		lastSnapTime: now,
		inbound:      make(map[*wire.Conn]bool),
		conns:        make(map[messaging.NodeID]*wire.Conn),
		quit:         make(chan struct{}),
	}
	// every node gets a full timeout to send its first heartbeat
	for id := range cfg.Nodes {
		c.lastSeen[id] = now
	}
	cfg.Logf("coord: started on %s, epoch=%d latest=%d", ln.Addr(), st.Epoch, st.LatestComplete)

	c.wg.Add(2)
	go c.acceptLoop()
	go c.tickLoop()
	return c, nil
}

func (c *Coordinator) Addr() string { return c.ln.Addr().String() }

func (c *Coordinator) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *Coordinator) Status() []NodeStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]NodeStatus, 0, len(c.cfg.Nodes))
	for id := range c.cfg.Nodes {
		out = append(out, NodeStatus{ID: id, Alive: !c.crashed[id], LastSeen: c.lastSeen[id]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// TakeSnapshot doesn't wait for completion; watch for EventSnapshotComplete.
func (c *Coordinator) TakeSnapshot() (uint64, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, ErrClosed
	}
	if c.inProgress != nil {
		c.mu.Unlock()
		return 0, ErrSnapshotInProgress
	}
	if len(c.crashed) > 0 {
		c.mu.Unlock()
		return 0, ErrNodeDown
	}
	next := c.state
	next.LastStarted = max(next.LastStarted, next.LatestComplete) + 1
	if err := saveState(c.cfg.Dir, next); err != nil {
		c.mu.Unlock()
		return 0, fmt.Errorf("coordinator: save state: %w", err)
	}
	c.state = next
	id := next.LastStarted
	now := time.Now()
	c.inProgress = &pending{id: id, started: now, done: make(map[messaging.NodeID]bool)}
	c.lastSnapTime = now
	epoch := c.state.Epoch
	c.mu.Unlock()

	c.emit(Event{Kind: EventSnapshotStarted, SnapshotID: id, Epoch: epoch})
	m := messaging.NewSnapshotStart(c.cfg.ID, c.cfg.Initiator, id)
	m.Epoch = epoch
	if err := c.send(c.cfg.Initiator, m); err != nil {
		// abandoned on timeout
		c.cfg.Logf("coord: snapshot %d: send start to %s: %v", id, c.cfg.Initiator, err)
	}
	return id, nil
}

// Rollback persists epoch+1, then tells every node to go back to the latest
// complete snapshot. sends are best effort for now (retries: sprint 2).
func (c *Coordinator) Rollback() (epoch, snapshotID uint64, err error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, 0, ErrClosed
	}
	abandoned := c.abandonLocked()
	next := c.state
	next.Epoch++
	if err := saveState(c.cfg.Dir, next); err != nil {
		c.mu.Unlock()
		return 0, 0, fmt.Errorf("coordinator: save state: %w", err)
	}
	c.state = next
	epoch, snapshotID = next.Epoch, next.LatestComplete
	c.mu.Unlock()

	if abandoned != 0 {
		c.emit(Event{Kind: EventSnapshotAbandoned, SnapshotID: abandoned, Epoch: epoch - 1})
	}
	c.emit(Event{Kind: EventRollback, SnapshotID: snapshotID, Epoch: epoch})
	for id := range c.cfg.Nodes {
		m := messaging.NewRollback(c.cfg.ID, id, snapshotID)
		m.Epoch = epoch
		if err := c.send(id, m); err != nil {
			c.cfg.Logf("coord: rollback: send to %s: %v", id, err)
		}
	}
	return epoch, snapshotID, nil
}

func (c *Coordinator) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	for conn := range c.inbound {
		conn.Close()
	}
	c.mu.Unlock()

	close(c.quit)
	err := c.ln.Close()
	c.connMu.Lock()
	for id, conn := range c.conns {
		conn.Close()
		delete(c.conns, id)
	}
	c.connMu.Unlock()
	c.wg.Wait()
	return err
}

func (c *Coordinator) acceptLoop() {
	defer c.wg.Done()
	for {
		nc, err := c.ln.Accept()
		if err != nil {
			return
		}
		if !c.startReader(wire.New(nc)) {
			return
		}
	}
}

// startReader also runs on dialed conns in case a node replies on them.
// returns false and closes conn if we're closed.
func (c *Coordinator) startReader(conn *wire.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		conn.Close()
		return false
	}
	c.inbound[conn] = true
	c.wg.Add(1)
	go c.readLoop(conn)
	return true
}

func (c *Coordinator) readLoop(conn *wire.Conn) {
	defer c.wg.Done()
	defer func() {
		conn.Close()
		c.mu.Lock()
		delete(c.inbound, conn)
		c.mu.Unlock()
	}()
	for {
		m, err := conn.Recv()
		if err != nil {
			return
		}
		c.handle(m)
	}
}

func (c *Coordinator) handle(m *messaging.Message) {
	switch m.Type {
	case messaging.MsgHeartbeat:
		c.onHeartbeat(m.From)
	case messaging.MsgSnapshotDone:
		c.onSnapshotDone(m)
	default:
		c.cfg.Logf("coord: ignoring unexpected %v", m)
	}
}

func (c *Coordinator) onHeartbeat(from messaging.NodeID) {
	c.mu.Lock()
	if _, ok := c.cfg.Nodes[from]; !ok {
		c.mu.Unlock()
		c.cfg.Logf("coord: heartbeat from unknown node %q", from)
		return
	}
	c.lastSeen[from] = time.Now()
	recovered := c.crashed[from]
	delete(c.crashed, from)
	epoch := c.state.Epoch
	c.mu.Unlock()

	if recovered {
		c.emit(Event{Kind: EventNodeRecovered, Node: from, Epoch: epoch})
	}
}

func (c *Coordinator) onSnapshotDone(m *messaging.Message) {
	c.mu.Lock()
	p := c.inProgress
	if _, ok := c.cfg.Nodes[m.From]; !ok || p == nil || p.id != m.SnapshotID || m.Epoch != c.state.Epoch {
		// unknown node, abandoned snapshot or old epoch
		c.mu.Unlock()
		return
	}
	p.done[m.From] = true
	if len(p.done) < len(c.cfg.Nodes) {
		c.mu.Unlock()
		return
	}
	// persist the completion record before anyone sees it complete (S2)
	next := c.state
	next.LatestComplete = p.id
	if err := saveState(c.cfg.Dir, next); err != nil {
		c.mu.Unlock()
		c.cfg.Logf("coord: snapshot %d: save completion record: %v", p.id, err)
		return // stays in progress until timeout
	}
	c.state = next
	c.inProgress = nil
	epoch := c.state.Epoch
	c.mu.Unlock()

	c.emit(Event{Kind: EventSnapshotComplete, SnapshotID: p.id, Epoch: epoch})
}

func (c *Coordinator) tickLoop() {
	defer c.wg.Done()
	t := time.NewTicker(c.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-c.quit:
			return
		case now := <-t.C:
			c.tick(now)
		}
	}
}

// a node that stops at t is caught at the first tick after t+timeout,
// i.e. within timeout + one interval (S5).
func (c *Coordinator) tick(now time.Time) {
	var events []Event
	takeSnapshot := false

	c.mu.Lock()
	epoch := c.state.Epoch
	ids := make([]messaging.NodeID, 0, len(c.cfg.Nodes))
	for id := range c.cfg.Nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	newCrash := false
	for _, id := range ids {
		if !c.crashed[id] && now.Sub(c.lastSeen[id]) > c.cfg.HeartbeatTimeout {
			c.crashed[id] = true
			newCrash = true
			events = append(events, Event{Kind: EventCrashDetected, Node: id, Epoch: epoch})
		}
	}
	if p := c.inProgress; p != nil && (newCrash || now.Sub(p.started) > c.cfg.SnapshotTimeout) {
		id := c.abandonLocked()
		events = append(events, Event{Kind: EventSnapshotAbandoned, SnapshotID: id, Epoch: epoch})
	}
	if c.cfg.SnapshotInterval > 0 && c.inProgress == nil && len(c.crashed) == 0 &&
		now.Sub(c.lastSnapTime) >= c.cfg.SnapshotInterval {
		takeSnapshot = true
	}
	c.mu.Unlock()

	for _, e := range events {
		if e.Kind == EventCrashDetected {
			c.cfg.Logf("coord: %s crashed (no heartbeat for %v)", e.Node, c.cfg.HeartbeatTimeout)
		}
		c.emit(e)
	}
	if newCrash && c.cfg.AutoRollback {
		if _, _, err := c.Rollback(); err != nil {
			c.cfg.Logf("coord: auto rollback: %v", err)
		}
	}
	if takeSnapshot {
		if _, err := c.TakeSnapshot(); err != nil && !errors.Is(err, ErrSnapshotInProgress) {
			c.cfg.Logf("coord: periodic snapshot: %v", err)
		}
	}
}

// abandonLocked returns the dropped snapshot's id, 0 if none.
func (c *Coordinator) abandonLocked() uint64 {
	p := c.inProgress
	if p == nil {
		return 0
	}
	c.inProgress = nil
	c.cfg.Logf("coord: snapshot %d abandoned (%d/%d nodes done)", p.id, len(p.done), len(c.cfg.Nodes))
	return p.id
}

const (
	dialTimeout  = time.Second
	writeTimeout = 2 * time.Second
)

// send retries once on a fresh conn if the cached one fails (node restarted).
func (c *Coordinator) send(to messaging.NodeID, m *messaging.Message) error {
	addr, ok := c.cfg.Nodes[to]
	if !ok {
		return fmt.Errorf("unknown node %q", to)
	}
	c.connMu.Lock()
	defer c.connMu.Unlock()
	select {
	case <-c.quit:
		return ErrClosed
	default:
	}
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		conn := c.conns[to]
		fresh := conn == nil
		if fresh {
			if conn, err = wire.Dial(addr, dialTimeout); err != nil {
				return err
			}
			if !c.startReader(conn) {
				return ErrClosed
			}
			c.conns[to] = conn
		}
		if err = conn.Send(m, writeTimeout); err == nil {
			return nil
		}
		conn.Close()
		delete(c.conns, to)
		if fresh {
			break
		}
	}
	return err
}

func (c *Coordinator) emit(e Event) {
	if c.cfg.OnEvent == nil {
		return
	}
	e.Time = time.Now()
	c.cfg.OnEvent(e)
}
