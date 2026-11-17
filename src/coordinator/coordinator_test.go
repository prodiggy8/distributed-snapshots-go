package coordinator

import (
	"net"
	"sync"
	"testing"
	"time"

	"p3/messaging"
	"p3/wire"
)

type fakeNode struct {
	t   *testing.T
	id  messaging.NodeID
	ln  net.Listener
	in  chan *messaging.Message
	out *wire.Conn

	stopHB chan struct{}
	hbWG   sync.WaitGroup

	mu       sync.Mutex
	accepted []net.Conn
}

func newFakeNode(t *testing.T, id messaging.NodeID) *fakeNode {
	t.Helper()
	n := &fakeNode{t: t, id: id, in: make(chan *messaging.Message, 100)}
	n.listen("127.0.0.1:0")
	t.Cleanup(func() { n.stopHeartbeats(); n.ln.Close() })
	return n
}

func (n *fakeNode) listen(addr string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		n.t.Fatal(err)
	}
	n.ln = ln
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			n.accepted = append(n.accepted, c)
			n.mu.Unlock()
			go func(conn *wire.Conn) {
				defer conn.Close()
				for {
					m, err := conn.Recv()
					if err != nil {
						return
					}
					n.in <- m
				}
			}(wire.New(c))
		}
	}()
}

// restart drops every connection and listens again on the same address.
func (n *fakeNode) restart() {
	addr := n.ln.Addr().String()
	n.ln.Close()
	n.mu.Lock()
	for _, c := range n.accepted {
		c.Close()
	}
	n.accepted = nil
	n.mu.Unlock()
	n.listen(addr)
}

func (n *fakeNode) connect(coordAddr string) {
	n.t.Helper()
	c, err := wire.Dial(coordAddr, time.Second)
	if err != nil {
		n.t.Fatal(err)
	}
	n.out = c
	n.t.Cleanup(func() { c.Close() })
}

func (n *fakeNode) send(m *messaging.Message) {
	n.t.Helper()
	if err := n.out.Send(m, time.Second); err != nil {
		n.t.Fatalf("%s send: %v", n.id, err)
	}
}

func (n *fakeNode) done(snap, epoch uint64) {
	m := messaging.NewSnapshotDone(n.id, "coord", snap)
	m.Epoch = epoch
	n.send(m)
}

func (n *fakeNode) startHeartbeats(every time.Duration) {
	n.stopHB = make(chan struct{})
	n.hbWG.Add(1)
	go func() {
		defer n.hbWG.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			n.out.Send(messaging.NewHeartbeat(n.id, "coord"), time.Second)
			select {
			case <-n.stopHB:
				return
			case <-t.C:
			}
		}
	}()
}

func (n *fakeNode) stopHeartbeats() {
	if n.stopHB != nil {
		close(n.stopHB)
		n.hbWG.Wait()
		n.stopHB = nil
	}
}

func (n *fakeNode) expect(typ messaging.MsgType, timeout time.Duration) *messaging.Message {
	n.t.Helper()
	select {
	case m := <-n.in:
		if m.Type != typ {
			n.t.Fatalf("%s: got %v, want type %d", n.id, m, typ)
		}
		return m
	case <-time.After(timeout):
		n.t.Fatalf("%s: no message of type %d within %v", n.id, typ, timeout)
		return nil
	}
}

type events struct {
	ch chan Event
}

func (e *events) wait(t *testing.T, kind EventKind, timeout time.Duration) Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev := <-e.ch:
			if ev.Kind == kind {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %v event within %v", kind, timeout)
			return Event{}
		}
	}
}

func (e *events) none(t *testing.T, kind EventKind, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case ev := <-e.ch:
			if ev.Kind == kind {
				t.Fatalf("unexpected event %v", ev)
			}
		case <-deadline:
			return
		}
	}
}

type cluster struct {
	coord *Coordinator
	nodes map[messaging.NodeID]*fakeNode
	ev    *events
	cfg   Config
}

var ids = []messaging.NodeID{"S", "F1", "F2", "L"}

func setup(t *testing.T, dir string, tweak func(*Config)) *cluster {
	t.Helper()
	cl := &cluster{nodes: map[messaging.NodeID]*fakeNode{}, ev: &events{ch: make(chan Event, 1000)}}
	addrs := map[messaging.NodeID]string{}
	for _, id := range ids {
		n := newFakeNode(t, id)
		cl.nodes[id] = n
		addrs[id] = n.ln.Addr().String()
	}
	cfg := Config{
		ListenAddr:        "127.0.0.1:0",
		Nodes:             addrs,
		Initiator:         "S",
		Dir:               dir,
		HeartbeatInterval: 20 * time.Millisecond,
		HeartbeatTimeout:  100 * time.Millisecond,
		SnapshotTimeout:   time.Hour,
		OnEvent:           func(e Event) { cl.ev.ch <- e },
		Logf:              t.Logf,
	}
	if tweak != nil {
		tweak(&cfg)
	}
	c, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl.coord, cl.cfg = c, cfg
	t.Cleanup(func() { c.Close() })
	for _, n := range cl.nodes {
		n.connect(c.Addr())
		n.startHeartbeats(cfg.HeartbeatInterval)
	}
	return cl
}

func TestSnapshotCompletesWhenAllNodesReport(t *testing.T) {
	dir := t.TempDir()
	cl := setup(t, dir, nil)

	id, err := cl.coord.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	start := cl.nodes["S"].expect(messaging.MsgSnapshotStart, time.Second)
	if start.SnapshotID != id {
		t.Fatalf("start for snap %d, want %d", start.SnapshotID, id)
	}
	if _, err := cl.coord.TakeSnapshot(); err != ErrSnapshotInProgress {
		t.Fatalf("second TakeSnapshot: err=%v, want ErrSnapshotInProgress", err)
	}

	// 3/4 reports plus stale ones must not complete it
	cl.nodes["S"].done(id, 0)
	cl.nodes["F1"].done(id, 0)
	cl.nodes["F2"].done(id, 0)
	cl.nodes["L"].done(id+7, 0) // wrong snapshot
	cl.nodes["L"].done(id, 3)   // wrong epoch
	cl.ev.none(t, EventSnapshotComplete, 200*time.Millisecond)
	if got := cl.coord.State().LatestComplete; got != 0 {
		t.Fatalf("LatestComplete=%d before all nodes reported", got)
	}

	cl.nodes["L"].done(id, 0)
	ev := cl.ev.wait(t, EventSnapshotComplete, time.Second)
	if ev.SnapshotID != id {
		t.Fatalf("completed snap %d, want %d", ev.SnapshotID, id)
	}
	// completion record is on disk before the event
	st, err := LoadState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if st.LatestComplete != id {
		t.Fatalf("on-disk LatestComplete=%d, want %d", st.LatestComplete, id)
	}
}

func TestPeriodicSnapshots(t *testing.T) {
	cl := setup(t, t.TempDir(), func(c *Config) { c.SnapshotInterval = 50 * time.Millisecond })
	var last uint64
	for i := 0; i < 3; i++ {
		start := cl.nodes["S"].expect(messaging.MsgSnapshotStart, time.Second)
		if start.SnapshotID <= last {
			t.Fatalf("snapshot IDs not increasing: %d after %d", start.SnapshotID, last)
		}
		last = start.SnapshotID
		for _, n := range cl.nodes {
			n.done(start.SnapshotID, 0)
		}
		cl.ev.wait(t, EventSnapshotComplete, time.Second)
	}
	if got := cl.coord.State().LatestComplete; got != last {
		t.Fatalf("LatestComplete=%d, want %d", got, last)
	}
}

func TestCrashDetectionAndRecovery(t *testing.T) {
	cl := setup(t, t.TempDir(), nil)
	cl.ev.none(t, EventCrashDetected, 300*time.Millisecond)

	f2 := cl.nodes["F2"]
	f2.stopHeartbeats()
	stopped := time.Now()
	ev := cl.ev.wait(t, EventCrashDetected, time.Second)
	if ev.Node != "F2" {
		t.Fatalf("crash detected for %s, want F2", ev.Node)
	}
	// S5: timeout + one interval, plus slack
	limit := cl.cfg.HeartbeatTimeout + cl.cfg.HeartbeatInterval + 50*time.Millisecond
	if took := ev.Time.Sub(stopped); took > limit {
		t.Fatalf("detection took %v, limit %v", took, limit)
	}
	if _, err := cl.coord.TakeSnapshot(); err != ErrNodeDown {
		t.Fatalf("TakeSnapshot with node down: err=%v, want ErrNodeDown", err)
	}
	for _, s := range cl.coord.Status() {
		if want := s.ID != "F2"; s.Alive != want {
			t.Fatalf("status %s alive=%v, want %v", s.ID, s.Alive, want)
		}
	}

	f2.startHeartbeats(cl.cfg.HeartbeatInterval)
	if ev := cl.ev.wait(t, EventNodeRecovered, time.Second); ev.Node != "F2" {
		t.Fatalf("recovered %s, want F2", ev.Node)
	}
	if _, err := cl.coord.TakeSnapshot(); err != nil {
		t.Fatalf("TakeSnapshot after recovery: %v", err)
	}
}

func TestCrashAbandonsSnapshot(t *testing.T) {
	cl := setup(t, t.TempDir(), nil)
	id, err := cl.coord.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	cl.nodes["S"].done(id, 0)
	cl.nodes["F1"].stopHeartbeats()
	if ev := cl.ev.wait(t, EventSnapshotAbandoned, time.Second); ev.SnapshotID != id {
		t.Fatalf("abandoned %d, want %d", ev.SnapshotID, id)
	}
	// late reports must not complete an abandoned snapshot (S2)
	for _, n := range cl.nodes {
		n.done(id, 0)
	}
	cl.ev.none(t, EventSnapshotComplete, 200*time.Millisecond)
	if got := cl.coord.State().LatestComplete; got != 0 {
		t.Fatalf("abandoned snapshot became complete: LatestComplete=%d", got)
	}
}

func TestSnapshotTimeout(t *testing.T) {
	cl := setup(t, t.TempDir(), func(c *Config) { c.SnapshotTimeout = 150 * time.Millisecond })
	id, _ := cl.coord.TakeSnapshot()
	if ev := cl.ev.wait(t, EventSnapshotAbandoned, time.Second); ev.SnapshotID != id {
		t.Fatalf("abandoned %d, want %d", ev.SnapshotID, id)
	}
	id2, err := cl.coord.TakeSnapshot()
	if err != nil || id2 <= id {
		t.Fatalf("next snapshot id=%d err=%v, want > %d", id2, err, id)
	}
}

func TestRollbackPersistsEpochAndNotifiesNodes(t *testing.T) {
	dir := t.TempDir()
	cl := setup(t, dir, nil)
	id, _ := cl.coord.TakeSnapshot()
	cl.nodes["S"].expect(messaging.MsgSnapshotStart, time.Second)
	for _, n := range cl.nodes {
		n.done(id, 0)
	}
	cl.ev.wait(t, EventSnapshotComplete, time.Second)

	epoch, snap, err := cl.coord.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if epoch != 1 || snap != id {
		t.Fatalf("Rollback = (epoch %d, snap %d), want (1, %d)", epoch, snap, id)
	}
	if st, _ := LoadState(dir); st.Epoch != 1 {
		t.Fatalf("on-disk epoch %d, want 1", st.Epoch)
	}
	for _, n := range cl.nodes {
		m := n.expect(messaging.MsgRollback, time.Second)
		if m.SnapshotID != id || m.Epoch != 1 {
			t.Fatalf("%s got %v, want snap %d epoch 1", n.id, m, id)
		}
	}
	// old-epoch reports don't count
	id2, _ := cl.coord.TakeSnapshot()
	for _, n := range cl.nodes {
		n.done(id2, 0)
	}
	cl.ev.none(t, EventSnapshotComplete, 200*time.Millisecond)
	for _, n := range cl.nodes {
		n.done(id2, 1)
	}
	cl.ev.wait(t, EventSnapshotComplete, time.Second)
}

func TestRestartKeepsState(t *testing.T) {
	dir := t.TempDir()
	cl := setup(t, dir, nil)
	id, _ := cl.coord.TakeSnapshot()
	for _, n := range cl.nodes {
		n.done(id, 0)
	}
	cl.ev.wait(t, EventSnapshotComplete, time.Second)
	cl.coord.Rollback()
	started, _ := cl.coord.TakeSnapshot() // never completed
	cl.coord.Close()

	cl2 := setup(t, dir, nil)
	st := cl2.coord.State()
	if st.Epoch != 1 || st.LatestComplete != id || st.LastStarted != started {
		t.Fatalf("state after restart = %+v, want epoch 1, latest %d, lastStarted %d", st, id, started)
	}
	next, err := cl2.coord.TakeSnapshot()
	if err != nil || next <= started {
		t.Fatalf("snapshot id after restart = %d (err %v), want > %d", next, err, started)
	}
}

// the first SnapshotStart after the initiator restarts must not be lost
func TestSendAfterNodeRestart(t *testing.T) {
	cl := setup(t, t.TempDir(), nil)
	s := cl.nodes["S"]
	id, _ := cl.coord.TakeSnapshot()
	s.expect(messaging.MsgSnapshotStart, time.Second)
	for _, n := range cl.nodes {
		n.done(id, 0)
	}
	cl.ev.wait(t, EventSnapshotComplete, time.Second)

	s.restart()
	time.Sleep(50 * time.Millisecond) // let the coordinator see the old conn close
	id2, err := cl.coord.TakeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if m := s.expect(messaging.MsgSnapshotStart, time.Second); m.SnapshotID != id2 {
		t.Fatalf("got start for %d, want %d", m.SnapshotID, id2)
	}
}

func TestAutoRollbackOnCrash(t *testing.T) {
	cl := setup(t, t.TempDir(), func(c *Config) { c.AutoRollback = true })
	cl.nodes["L"].stopHeartbeats()
	ev := cl.ev.wait(t, EventRollback, time.Second)
	if ev.Epoch != 1 {
		t.Fatalf("rollback epoch %d, want 1", ev.Epoch)
	}
	cl.nodes["S"].expect(messaging.MsgRollback, time.Second)
}
