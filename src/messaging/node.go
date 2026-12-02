package messaging

import (
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"
)

// App is the two functions the application provides to the library; snapshots and rollback use them.
type App interface {
	GetState() []byte          // Called when saving state in R1/R2; exports the current state.
	RestoreState(state []byte) // Called on rollback in Sprint 2; restores the state.
}

// Config holds settings other than addresses.
type Config struct {
	CoordID     NodeID // Coordinator's name, e.g. "coord". R5 sends "done" to it; markers exclude it.
	SnapshotDir string // R5 writes snapshot files to this directory.

	HeartbeatInterval time.Duration // If set (with CoordID), the node tells the coordinator it is alive this often.
}

// Node holds all of one node's state in the messaging layer.
type Node struct {
	id       NodeID
	addr     string
	peers    map[NodeID]string
	app      App // nil for nodes that do not take part in snapshots (the coordinator).
	cfg      Config
	appPeers []NodeID // All nodes except self and the coordinator: markers go to them, and we wait for theirs.

	mu    sync.Mutex // Guards out and epoch.
	out   map[NodeID]*peerConn
	epoch uint64

	inbox chan *Message

	// Everything Close must release: the listener plus every connection (outgoing and incoming).
	connMu sync.Mutex
	ln     net.Listener
	conns  []net.Conn

	// The fields below are used only by the app goroutine (the one that calls Send/Recv/Poll), so they need no lock.
	recvSeq    map[NodeID]uint64 // Number of app messages on peer -> me delivered to the app (recorded at save time).
	pending    *Message          // App message found by Poll, kept for the next Recv.
	snap       *snapshotState    // Snapshot in progress; nil means none.
	lastSnapID uint64            // Highest snapshot ID this node has started; older markers are ignored.
	held       []*Message        // Messages from a newer epoch, kept until this node rolls back to that epoch.
	restarted  bool              // Started with snapshots on disk: its state is lost, so it skips snapshots until rolled back.
	queued     []*Message        // Handled before the inbox: after a rollback, the recorded in-flight messages, then held messages of the new epoch.
}

// peerConn is the outgoing connection to one peer. Its lock covers numbering and writing,
// so a send stuck on one slow peer does not block sends to others (e.g. heartbeats).
type peerConn struct {
	mu   sync.Mutex
	conn net.Conn // nil until the first send, and after the peer closes it.
	enc  *gob.Encoder
	seq  uint64 // Number of app messages sent to this peer.
}

// NewNode starts listening. Connections to peers are opened on the first send, so a
// peer that is not up yet does not stop the node from starting.
// app and cfg are for snapshots; nodes that do not take part (such as the coordinator) pass nil and Config{}.
func NewNode(id NodeID, addr string, peers map[NodeID]string, app App, cfg Config) (*Node, error) {
	n := &Node{
		id:      id,
		addr:    addr,
		peers:   peers,
		app:     app,
		cfg:     cfg,
		out:     make(map[NodeID]*peerConn),
		inbox:   make(chan *Message, 1024),
		recvSeq: make(map[NodeID]uint64),
	}

	for p := range peers {
		if p == id {
			continue
		}
		n.out[p] = &peerConn{}
		if p != cfg.CoordID { // appPeers: every node except self and the coordinator.
			n.appPeers = append(n.appPeers, p)
		}
	}
	if err := n.listen(); err != nil {
		return nil, err
	}
	if old, _ := filepath.Glob(filepath.Join(cfg.SnapshotDir, "snap-*")); len(old) > 0 {
		n.restarted = true
	}
	if cfg.CoordID != "" && cfg.HeartbeatInterval > 0 {
		go n.heartbeats()
	}
	return n, nil
}

// heartbeats runs for the node's lifetime. A failed send is fine: the coordinator notices the silence.
// Each heartbeat carries the process start time, so the coordinator also notices a restart
// that was faster than the heartbeat timeout.
func (n *Node) heartbeats() {
	started := binary.BigEndian.AppendUint64(nil, uint64(time.Now().UnixNano()))
	for t := time.NewTicker(n.cfg.HeartbeatInterval); ; <-t.C { // the first one right away
		hb := NewHeartbeat(n.id, n.cfg.CoordID)
		hb.Payload = started
		n.SendMessage(hb)
	}
}

func dialWithRetry(addr string, timeout time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			return conn, nil
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ---------- Receive: steps 4 and 5 ----------

func (n *Node) listen() error {
	ln, err := net.Listen("tcp", n.addr)
	if err != nil {
		return err
	}
	n.connMu.Lock()
	n.ln = ln
	n.connMu.Unlock()
	go n.acceptLoop(ln)
	return nil
}

func (n *Node) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		n.trackConn(conn)
		go n.readLoop(conn)
	}
}

// trackConn remembers a connection so Close can release it.
func (n *Node) trackConn(c net.Conn) {
	n.connMu.Lock()
	n.conns = append(n.conns, c)
	n.connMu.Unlock()
}

// Close releases the node's port and all of its connections. Call it when the node is done
// (tests and benchmarks use it so the next run can bind the same port).
// Goroutines blocked in Recv are not woken up; they are simply left behind.
func (n *Node) Close() {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	if n.ln != nil {
		n.ln.Close()
		n.ln = nil
	}
	for _, c := range n.conns {
		c.Close()
	}
	n.conns = nil
}

func (n *Node) readLoop(conn net.Conn) {
	defer conn.Close()
	dec := gob.NewDecoder(conn)
	for {
		m := &Message{}
		if err := dec.Decode(m); err != nil {
			return
		}
		n.inbox <- m
	}
}

// ---------- Send: steps 1, 2, 3 ----------

// Send is for the application: it sends one app message. It does not handle control
// messages, so state is never saved between an app's Recv and the Sends that follow it.
// A node that only sends (like S) must call Poll between sends.
// Call Send only from the app goroutine (the same one that calls Recv).
func (n *Node) Send(to NodeID, payload []byte) error {
	return n.SendMessage(NewAppMessage(n.id, to, payload))
}

func (n *Node) SendMessage(m *Message) error {
	n.mu.Lock()
	pc, ok := n.out[m.To]
	epoch := n.epoch
	n.mu.Unlock()
	if !ok {
		return fmt.Errorf("send %v: unknown peer %s", m, m.To)
	}

	pc.mu.Lock()
	defer pc.mu.Unlock()
	m.Epoch = epoch
	if m.Type == MsgApp { // Only app messages get a sequence number.
		pc.seq++
		m.Seq = pc.seq
	}
	// Try the current connection, then once more on a fresh one (the peer may have restarted).
	for try := 0; try < 2; try++ {
		if pc.conn == nil {
			if err := n.dial(m.To, pc); err != nil {
				return fmt.Errorf("send %v: %v", m, err)
			}
		}
		if pc.enc.Encode(m) == nil {
			return nil
		}
		pc.conn.Close()
		pc.conn, pc.enc = nil, nil
	}
	return fmt.Errorf("send %v: write failed twice", m)
}

// dial connects to peer, retrying for up to a second (it may be starting). Called with pc.mu held.
// A goroutine reads the connection only to notice when the peer closes it, so the next send
// redials instead of writing into a dead connection and losing the message.
func (n *Node) dial(peer NodeID, pc *peerConn) error {
	conn, err := dialWithRetry(n.peers[peer], time.Second)
	if err != nil {
		return err
	}
	n.trackConn(conn) // So Close can release it.
	pc.conn, pc.enc = conn, gob.NewEncoder(conn)
	go func() {
		io.Copy(io.Discard, conn) // Returns when the peer closes the connection.
		pc.mu.Lock()
		if pc.conn == conn {
			conn.Close()
			pc.conn, pc.enc = nil, nil
		}
		pc.mu.Unlock()
	}()
	return nil
}

// ---------- Take: step 6 ----------

// Recv is for the application: it returns the next app message.
// Control messages (snapshot start, marker) are not shown to the app; they are passed to the snapshot logic here.
func (n *Node) Recv() (NodeID, []byte, error) {
	for {
		m := n.next()
		if !n.accept(m) { // Drop or hold by epoch (S3).
			continue
		}
		if m.Type == MsgApp {
			n.deliver(m)
			return m.From, m.Payload, nil
		}
		n.handleControl(m) // R1/R2/R4, in snapshot.go
	}
}

// Poll does not block: it handles control messages that have already arrived and returns.
// A node that only sends (like S) calls it between sends, where its state is consistent.
// Since S doesn't receive, Recv would block forever! That's the only reason why this exists.
// It's a hack.
func (n *Node) Poll() {
	for n.pending == nil {
		var m *Message
		if len(n.queued) > 0 {
			m = n.queued[0]
			n.queued = n.queued[1:]
		} else {
			select {
			case m = <-n.inbox:
			default:
				return // Nothing waiting.
			}
		}
		if !n.accept(m) { // Drop or hold by epoch (S3).
			continue
		}
		if m.Type == MsgApp {
			// This should NEVER happen in our demo
			// Dead code - safe to delete
			n.pending = m // Keep it for the next Recv, so order is preserved.
			return
		}
		n.handleControl(m)
	}
}

// currentEpoch reads the epoch under the lock, because SendMessage reads it too.
func (n *Node) currentEpoch() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.epoch
}

// accept applies the epoch rule (spec S3) to a message taken from the inbox.
// It returns false if the message must not be handled now:
// an older epoch means it was sent before a rollback, so it is dropped;
// a newer epoch means this node has not rolled back yet, so it is held.
// Rollback messages are always accepted, since they are what moves a node to the new epoch.
func (n *Node) accept(m *Message) bool {
	if m.Type == MsgRollback {
		return true
	}
	cur := n.currentEpoch()
	switch {
	case m.Epoch < cur:
		log.Printf("%s: dropping %v from old epoch (now %d)", n.id, m, cur)
		return false
	case m.Epoch > cur:
		n.held = append(n.held, m)
		return false
	}
	return true
}

func (n *Node) next() *Message {
	if len(n.queued) > 0 {
		m := n.queued[0]
		n.queued = n.queued[1:]
		return m
	}
	if n.pending != nil {
		m := n.pending
		n.pending = nil
		return m
	}
	return <-n.inbox
}

// deliver is called when an app message is handed to the app: count it and record it per R3.
func (n *Node) deliver(m *Message) {
	n.recvSeq[m.From]++
	n.recordIfNeeded(m)
}

// RecvMessage returns any message without snapshot handling.
// The coordinator uses it to receive heartbeats and "snapshot done" messages.
func (n *Node) RecvMessage() *Message {
	return <-n.inbox
}
