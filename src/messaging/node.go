package messaging

import (
	"encoding/gob"
	"fmt"
	"net"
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
}

// Node holds all of one node's state in the messaging layer.
type Node struct {
	id       NodeID
	addr     string
	peers    map[NodeID]string
	app      App // nil for nodes that do not take part in snapshots (the coordinator).
	cfg      Config
	appPeers []NodeID // All nodes except self and the coordinator: markers go to them, and we wait for theirs.

	mu       sync.Mutex // Guards the three fields below.
	encoders map[NodeID]*gob.Encoder
	sendSeq  map[NodeID]uint64 // Number of app messages sent on me -> peer.
	epoch    uint64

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
}

// NewNode starts a node: listen first, then connect to every other node.
// app and cfg are for snapshots; nodes that do not take part (such as the coordinator) pass nil and Config{}.
func NewNode(id NodeID, addr string, peers map[NodeID]string, app App, cfg Config) (*Node, error) {
	n := &Node{
		id:       id,
		addr:     addr,
		peers:    peers,
		app:      app,
		cfg:      cfg,
		encoders: make(map[NodeID]*gob.Encoder),
		sendSeq:  make(map[NodeID]uint64),
		inbox:    make(chan *Message, 1024),
		recvSeq:  make(map[NodeID]uint64),
	}

	// appPeers: every node except self and the coordinator.
	for p := range peers {
		if p != id && p != cfg.CoordID {
			n.appPeers = append(n.appPeers, p)
		}
	}

	if err := n.listen(); err != nil {
		return nil, err
	}
	for peerID, peerAddr := range peers {
		if peerID == id {
			continue
		}
		conn, err := dialWithRetry(peerAddr, 10*time.Second)
		if err != nil {
			n.Close() // Release the listener and the connections opened so far.
			return nil, fmt.Errorf("connect to %s: %v", peerID, err)
		}
		n.trackConn(conn)
		n.encoders[peerID] = gob.NewEncoder(conn)
	}
	return n, nil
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

// Send is for the application: it sends one app message.
// It first handles any control messages that have already arrived (Poll), so a send-only
// node like S still starts snapshots and forwards markers. A snapshot taken here records
// this message as not yet sent.
// Call Send only from the app goroutine (the same one that calls Recv).
func (n *Node) Send(to NodeID, payload []byte) error {
	n.Poll()
	return n.SendMessage(NewAppMessage(n.id, to, payload))
}

func (n *Node) SendMessage(m *Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	enc, ok := n.encoders[m.To] // The connection to m.To, set up in NewNode or by redial.
	if !ok {
		return fmt.Errorf("send %v: no connection to %s", m, m.To)
	}
	m.Epoch = n.epoch
	if m.Type == MsgApp { // Only app messages get a sequence number.
		n.sendSeq[m.To]++
		m.Seq = n.sendSeq[m.To]
	}
	if enc.Encode(m) == nil { // Try the current connection first.
		return nil
	}
	// The write failed: the peer may have restarted. Connect again once and retry.
	if err := n.redial(m.To); err != nil {
		return fmt.Errorf("send %v: %v", m, err)
	}
	return n.encoders[m.To].Encode(m)
}

// redial connects to peer again and replaces its encoder.
// Called from SendMessage when a write fails, with n.mu held.
func (n *Node) redial(peer NodeID) error {
	conn, err := net.DialTimeout("tcp", n.peers[peer], time.Second) // Wait at most 1 second.
	if err != nil {
		return err // The peer is not up yet.
	}
	n.trackConn(conn)                       // So Close can release it.
	n.encoders[peer] = gob.NewEncoder(conn) // Later sends use the new connection.
	return nil
}

// ---------- Take: step 6 ----------

// Recv is for the application: it returns the next app message.
// Control messages (snapshot start, marker) are not shown to the app; they are passed to the snapshot logic here.
func (n *Node) Recv() (NodeID, []byte, error) {
	for {
		m := n.next()
		if m.Type == MsgApp {
			n.deliver(m)
			return m.From, m.Payload, nil
		}
		n.handleControl(m) // R1/R2/R4, in snapshot.go
	}
}

// Poll does not block: it handles control messages that have already arrived and returns.
// Send calls it automatically. Call it yourself only if the app goes a long time without calling Send or Recv.
func (n *Node) Poll() {
	for n.pending == nil {
		select {
		case m := <-n.inbox:
			if m.Type == MsgApp {
				n.pending = m
				return
			}
			n.handleControl(m)
		default:
			return
		}
	}
}

func (n *Node) next() *Message {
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
