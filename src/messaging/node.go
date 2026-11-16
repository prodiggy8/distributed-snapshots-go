package messaging

import (
	"encoding/gob" // Encode a Message into bytes on the connection / decode a whole Message from it
	"fmt"          // Build error messages
	"log"          // Logging (with timestamps)
	"net"          // TCP: Listen, Accept, Dial, Conn
	"sync"         // Mutex
	"time"         // Wait between connection retries
)

// Path of one message from F2 to L:
//
//   F2 (sender)                                L (receiver)
//   (1) Send("L", data)
//   (2) fill in Seq and Epoch
//   (3) write to encoders["L"]  -- TCP conn -->  (4) readLoop decodes the whole Message
//                                                (5) puts it into inbox
//                                                (6) Recv takes it out and hands it to the app

// ==================== Node struct (task 2a) ====================

// Node holds all of one node's state in the messaging layer.
// S, F1, F2, L, and the coordinator each have one.
type Node struct {
	id    NodeID            // Own name, e.g. "F2". Put into From when sending.
	addr  string            // Own listen address. Others connect here to send to me (needed for step 4).
	peers map[NodeID]string // Addresses of the other nodes. Passed in so tests can substitute proxy addresses.

	mu sync.Mutex // Guards the three fields below: only one goroutine at a time numbers messages and writes to a connection.

	encoders map[NodeID]*gob.Encoder // One per peer: encoder for the me -> peer connection (used in step 3).
	sendSeq  map[NodeID]uint64       // Number of app messages sent on the me -> peer channel (used in step 2).
	epoch    uint64                  // Current round; always 0 in Sprint 1 (used in step 2).

	inbox chan *Message // Messages from all incoming connections queue here (step 5 puts, step 6 takes).
}

// ==================== Starting a node (task 2d) ====================

// NewNode starts a node: first get ready to receive (listen), then get ready
// to send (connect to every other node).
// addr: own listen address. peers: addresses of all nodes (including self is fine; it is skipped).
// The proposal also has an app parameter (GetState/RestoreState); it is added in task 3 (snapshots).
func NewNode(id NodeID, addr string, peers map[NodeID]string) (*Node, error) {
	// Maps and channels must be made first; writing to a nil map panics.
	n := &Node{
		id:       id,
		addr:     addr,
		peers:    peers,
		encoders: make(map[NodeID]*gob.Encoder),
		sendSeq:  make(map[NodeID]uint64),
		inbox:    make(chan *Message, 1024), // Buffered: readLoop does not block if Recv is not called right away.
	}

	// Get ready to receive: listen first so other nodes' retries connect as soon as possible.
	if err := n.listen(); err != nil {
		return nil, err
	}

	// Get ready to send: connect to each other node; each connection is used only for me -> peer.
	for peerID, peerAddr := range peers {
		if peerID == id {
			continue // Do not connect to self.
		}
		conn, err := dialWithRetry(peerAddr, 10*time.Second) // The peer may not have started yet.
		if err != nil {
			return nil, fmt.Errorf("connect to %s: %v", peerID, err)
		}
		n.encoders[peerID] = gob.NewEncoder(conn)
	}
	return n, nil
}

// dialWithRetry tries to connect every 100 ms and gives up after timeout.
// Reason: nodes are separate programs that start in any order, so the first attempt is likely refused.
func dialWithRetry(addr string, timeout time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			return conn, nil
		}
		if time.Now().After(deadline) {
			return nil, err // Waited too long; the peer probably did not start.
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ==================== Receive: steps 4 and 5 (task 2b) ====================

// listen listens on the node's own address and starts a goroutine that keeps accepting incoming connections.
func (n *Node) listen() error {
	ln, err := net.Listen("tcp", n.addr)
	if err != nil {
		return err // e.g. the port is already in use.
	}
	go n.acceptLoop(ln) // Separate goroutine so NewNode can go on to connect to others.
	return nil
}

// acceptLoop starts one reader goroutine for each incoming connection.
// For L: F1, F2, and the coordinator connect in, one reader each.
func (n *Node) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return // Exit when the listener is closed.
		}
		go n.readLoop(conn) // One reader per connection: an idle connection does not block the others.
	}
}

// readLoop handles one incoming connection: (4) decode a whole message, (5) put it into inbox.
func (n *Node) readLoop(conn net.Conn) {
	defer conn.Close()
	dec := gob.NewDecoder(conn) // Paired with the peer's gob.Encoder.
	for {
		m := &Message{}
		if err := dec.Decode(m); err != nil {
			return // Peer disconnected (e.g. crashed); this goroutine ends, other connections are unaffected.
		}
		n.inbox <- m
	}
}

// ==================== Send: steps 1, 2, 3 (task 2c) ====================

// Send is for the application (the pipeline) and matches the proposal's interface. Step 1.
// Example: F2 forwards a transaction: node.Send("L", t2Bytes)
func (n *Node) Send(to NodeID, payload []byte) error {
	return n.SendMessage(NewAppMessage(n.id, to, payload))
}

// SendMessage sends a whole message, doing steps 2 and 3.
// The snapshot module (markers) and the coordinator (instructions) call it directly.
func (n *Node) SendMessage(m *Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	enc, ok := n.encoders[m.To] // Encoder to m.To, set up in NewNode.
	if !ok {
		return fmt.Errorf("send %v: no connection to %s", m, m.To)
	}

	// Step 2: fill in the fields the constructors leave empty.
	m.Epoch = n.epoch
	if m.Type == MsgApp { // Only app messages are numbered; task 3 explains why.
		n.sendSeq[m.To]++
		m.Seq = n.sendSeq[m.To] // The first message on a channel is 1.
	}

	// Step 3: write the whole message to the connection; the peer's readLoop reads it back whole.
	if err := enc.Encode(m); err != nil {
		return fmt.Errorf("send %v: %v", m, err) // e.g. the peer crashed.
	}
	return nil
}

// ==================== Take: step 6 (task 2e) ====================

// Recv is for the application and matches the proposal's interface: it returns
// the sender and data of the next app message. Control messages (markers etc.)
// are not shown to the application; the library handles them and keeps waiting.
// The third return value is always nil for now; in Sprint 2 rollback returns ErrRolledBack.
func (n *Node) Recv() (NodeID, []byte, error) {
	for {
		m := n.RecvMessage()
		if m.Type == MsgApp {
			return m.From, m.Payload, nil
		}
		n.handleControl(m)
	}
}

// RecvMessage returns the next message in inbox, of any type. It blocks while inbox is empty.
// The coordinator uses it to receive heartbeats and "snapshot done" messages.
func (n *Node) RecvMessage() *Message {
	return <-n.inbox
}

// handleControl handles the library's own control messages.
// Task 3 adds handling for markers and snapshot start here.
func (n *Node) handleControl(m *Message) {
	log.Printf("%s: control message not handled yet: %v", n.id, m)
}
