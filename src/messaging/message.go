// Package messaging is the message layer: every node, the snapshot module,
// and the coordinator send and receive messages through it.
package messaging

import "fmt"

// NodeID is a node's name, e.g. "S", "F1", "F2", "L", "coord".
// It is a string so logs show "F2->L" directly, matching the naming in the proposal.
type NodeID string

// MsgType is the kind of a message. A receiver checks it first: MsgApp is
// handed to the application; every other type is handled by the library.
type MsgType int

// iota numbers the constants automatically: MsgApp = 0, MsgMarker = 1, and so on.
const (
	MsgApp           MsgType = iota // Application message, e.g. a transaction. Only these count toward Seq.
	MsgMarker                       // Chandy-Lamport marker, handled by the snapshot module.
	MsgHeartbeat                    // Node -> coordinator: "I am alive".
	MsgSnapshotStart                // Coordinator -> initiator: start snapshot number SnapshotID.
	MsgSnapshotDone                 // Node -> coordinator: my part of snapshot SnapshotID is on disk.
	MsgRollback                     // Coordinator -> node: roll back to snapshot SnapshotID (Sprint 2).
)

// Message is a single message sent between nodes.
type Message struct {
	Type MsgType // Kind of message.

	From NodeID // Sender.
	To   NodeID // Receiver. From and To together identify the channel, e.g. F2->L.

	// Seq is the index of this application message on its channel, starting at 1.
	// Only MsgApp carries it. Send fills it in; callers do not.
	// The S1 check uses it to count how many messages were sent and received.
	Seq uint64

	// Epoch is the current round; it increments on every rollback. Always 0 in Sprint 1.
	// Send fills it in. It is included now so the format does not change in Sprint 2.
	Epoch uint64

	// SnapshotID is the snapshot number. Used by marker, snapshot start,
	// snapshot done, and rollback messages.
	SnapshotID uint64

	// Payload is the application's own data; the library does not inspect it.
	// The application is responsible for encoding and decoding it.
	Payload []byte
}

// ---------- Constructors: one per message type ----------
// Rule: take only the fields the caller actually knows. Send fills in Seq and Epoch.

// NewAppMessage creates an application message, e.g. F2 forwarding a transaction to L.
func NewAppMessage(from, to NodeID, payload []byte) *Message {
	return &Message{Type: MsgApp, From: from, To: to, Payload: payload}
}

// NewMarker creates a marker for snapshot snapshotID. snapshotID is required.
func NewMarker(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgMarker, From: from, To: to, SnapshotID: snapshotID}
}

// NewHeartbeat creates a heartbeat from a node to the coordinator.
func NewHeartbeat(from, to NodeID) *Message {
	return &Message{Type: MsgHeartbeat, From: from, To: to}
}

// NewSnapshotStart creates the coordinator's instruction telling the initiator
// to start snapshot snapshotID.
func NewSnapshotStart(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgSnapshotStart, From: from, To: to, SnapshotID: snapshotID}
}

// NewSnapshotDone creates a node's notice that its part of snapshot snapshotID
// is on disk. The coordinator writes the completion record only after it has
// received this message from every node (spec S2).
func NewSnapshotDone(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgSnapshotDone, From: from, To: to, SnapshotID: snapshotID}
}

// NewRollback creates a rollback instruction: return to snapshot snapshotID. Used in Sprint 2.
func NewRollback(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgRollback, From: from, To: to, SnapshotID: snapshotID}
}

// ---------- Printing ----------

// String makes fmt and log print messages in a readable form (Stringer interface).
// Usage: log.Printf("recv %v", m)  ->  recv [Marker F2->L snap=1 epoch=0]
func (m *Message) String() string {
	switch m.Type {
	case MsgApp:
		return fmt.Sprintf("[App %s->%s seq=%d epoch=%d len=%d]",
			m.From, m.To, m.Seq, m.Epoch, len(m.Payload))
	case MsgMarker:
		return fmt.Sprintf("[Marker %s->%s snap=%d epoch=%d]",
			m.From, m.To, m.SnapshotID, m.Epoch)
	case MsgHeartbeat:
		return fmt.Sprintf("[Heartbeat %s->%s]", m.From, m.To)
	case MsgSnapshotStart:
		return fmt.Sprintf("[SnapshotStart %s->%s snap=%d]", m.From, m.To, m.SnapshotID)
	case MsgSnapshotDone:
		return fmt.Sprintf("[SnapshotDone %s->%s snap=%d]", m.From, m.To, m.SnapshotID)
	case MsgRollback:
		return fmt.Sprintf("[Rollback %s->%s snap=%d]", m.From, m.To, m.SnapshotID)
	default:
		// Should not happen normally; if a malformed message arrives, the log shows its type number.
		return fmt.Sprintf("[Unknown type=%d %s->%s]", m.Type, m.From, m.To)
	}
}
