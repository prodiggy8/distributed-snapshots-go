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

// App is what the application gives the library for snapshots and rollbacks.
type App interface {
	GetState() []byte          // called when a snapshot starts
	RestoreState(state []byte) // called on rollback; nil means the initial state
}

// Config holds a node's settings other than addresses.
type Config struct {
	CoordID           NodeID        // gets heartbeats and snapshot done messages, no markers
	SnapshotDir       string        // where snapshot files are written
	HeartbeatInterval time.Duration // 0 sends no heartbeats
}

// Node is one node's state in the messaging layer.
type Node struct {
	id       NodeID
	addr     string
	peers    map[NodeID]string
	app      App // nil for nodes not in snapshots, i.e. the coordinator
	cfg      Config
	appPeers []NodeID // markers go to them, and we wait for theirs

	mu    sync.Mutex // guards out and epoch
	out   map[NodeID]*peerConn
	epoch uint64

	inbox chan *Message

	// everything Close must release
	connMu sync.Mutex
	ln     net.Listener
	conns  []net.Conn

	// used only by the app goroutine, so no lock
	recvSeq    map[NodeID]uint64 // app messages delivered per channel
	snap       *snapshotState    // snapshot in progress, nil if none
	lastSnapID uint64            // highest snapshot started; older ones are ignored
	held       []*Message        // newer epoch, kept until we roll back to it
	restarted  bool              // snapshots on disk at start: skip snapshots until rolled back
	queued     []*Message        // replayed before the inbox after a rollback
}

// peerConn is the connection to one peer, locked on its own so a slow peer
// doesn't block sends to others.
type peerConn struct {
	mu   sync.Mutex
	conn net.Conn // nil until the first send, and after the peer closes it
	enc  *gob.Encoder
	seq  uint64 // app messages sent
}

// NewNode starts listening; peers are dialed on the first send. Nodes not in
// snapshots, i.e. the coordinator, pass a nil app.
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
		if p != cfg.CoordID { // appPeers: every node except self and the coordinator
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

// heartbeats carry the process start time, so the coordinator also notices a
// restart faster than its timeout.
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

// Close releases the port and every connection, so tests can reuse the port.
// Goroutines blocked in Recv are left behind.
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

// Send sends an app message. It handles no control messages, so no state is
// saved between a Recv and its Sends. Call it from the app goroutine only.
func (n *Node) Send(to NodeID, payload []byte) error {
	return n.SendMessage(NewAppMessage(n.id, to, payload))
}

// SendMessage numbers m if it's an app message, stamps the epoch and sends it.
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
	if m.Type == MsgApp {
		pc.seq++
		m.Seq = pc.seq
	}
	// try the current connection, then a fresh one (the peer may have restarted)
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

// dial connects to peer with pc.mu held. A goroutine watches for the peer
// closing it, so the next send redials instead of losing the message.
func (n *Node) dial(peer NodeID, pc *peerConn) error {
	conn, err := dialWithRetry(n.peers[peer], time.Second)
	if err != nil {
		return err
	}
	n.trackConn(conn)
	pc.conn, pc.enc = conn, gob.NewEncoder(conn)
	go func() {
		io.Copy(io.Discard, conn) // returns when the peer closes it
		pc.mu.Lock()
		if pc.conn == conn {
			conn.Close()
			pc.conn, pc.enc = nil, nil
		}
		pc.mu.Unlock()
	}()
	return nil
}

// Recv returns the next app message, handling control messages on the way.
func (n *Node) Recv() (NodeID, []byte) {
	for {
		m := n.next()
		if !n.accept(m) { // wrong epoch: dropped or held
			continue
		}
		if m.Type == MsgApp {
			n.deliver(m)
			return m.From, m.Payload
		}
		n.handleControl(m)
	}
}

// Poll handles control messages already arrived, without blocking. Only for
// nodes that never receive app messages; it calls them between sends.
func (n *Node) Poll() {
	for {
		var m *Message
		if len(n.queued) > 0 {
			m = n.queued[0]
			n.queued = n.queued[1:]
		} else {
			select {
			case m = <-n.inbox:
			default:
				return // nothing waiting
			}
		}
		if !n.accept(m) { // wrong epoch: dropped or held
			continue
		}
		if m.Type == MsgApp {
			log.Printf("%s: Poll dropping %v: nodes that call Poll must not receive app messages", n.id, m)
			continue
		}
		n.handleControl(m)
	}
}

// currentEpoch reads the epoch under the lock, since SendMessage reads it too.
func (n *Node) currentEpoch() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.epoch
}

// accept drops older-epoch messages and holds newer ones until our rollback.
// Rollbacks are always accepted: they move the node to the new epoch.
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
	return <-n.inbox
}

// deliver counts an app message for the app and records it if a snapshot needs it.
func (n *Node) deliver(m *Message) {
	n.recvSeq[m.From]++
	n.recordIfNeeded(m)
}

// RecvMessage returns any message without snapshot handling; for the coordinator.
func (n *Node) RecvMessage() *Message {
	return <-n.inbox
}
