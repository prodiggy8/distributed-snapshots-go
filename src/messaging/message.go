// Package messaging sends messages between nodes over in-order channels and
// takes Chandy-Lamport snapshots and rollbacks on top of them.
package messaging

import "fmt"

// NodeID is a node's name, e.g. "F1"; a string so logs are readable.
type NodeID string

// MsgType is a message's kind: MsgApp goes to the app, the rest to the library.
type MsgType int

const (
	MsgApp           MsgType = iota // app data, e.g. a transaction; the only type with a seq
	MsgMarker                       // chandy-lamport marker
	MsgHeartbeat                    // node -> coordinator: alive
	MsgSnapshotStart                // coordinator -> initiator: start snapshot SnapshotID
	MsgSnapshotDone                 // node -> coordinator: my part of SnapshotID is on disk
	MsgRollback                     // coordinator -> node: go back to snapshot SnapshotID
)

// Message is one message; From and To identify its channel.
type Message struct {
	Type       MsgType
	From       NodeID
	To         NodeID
	Seq        uint64 // app messages only: position on its channel, from 1; set by Send
	Epoch      uint64 // +1 per rollback, so older messages can be dropped; set by Send
	SnapshotID uint64 // marker, snapshot start/done and rollback only
	Payload    []byte // app data, opaque to the library
}

// NewAppMessage creates an app message. Constructors take only what the caller
// knows; Send fills in Seq and Epoch.
func NewAppMessage(from, to NodeID, payload []byte) *Message {
	return &Message{Type: MsgApp, From: from, To: to, Payload: payload}
}

// NewMarker creates a marker for snapshot snapshotID.
func NewMarker(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgMarker, From: from, To: to, SnapshotID: snapshotID}
}

// NewHeartbeat creates a heartbeat from a node to the coordinator.
func NewHeartbeat(from, to NodeID) *Message {
	return &Message{Type: MsgHeartbeat, From: from, To: to}
}

// NewSnapshotStart tells the initiator to start snapshot snapshotID.
func NewSnapshotStart(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgSnapshotStart, From: from, To: to, SnapshotID: snapshotID}
}

// NewSnapshotDone tells the coordinator this node's part of snapshotID is on
// disk; the snapshot is complete once every node sent one.
func NewSnapshotDone(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgSnapshotDone, From: from, To: to, SnapshotID: snapshotID}
}

// NewRollback tells a node to go back to snapshot snapshotID.
func NewRollback(from, to NodeID, snapshotID uint64) *Message {
	return &Message{Type: MsgRollback, From: from, To: to, SnapshotID: snapshotID}
}

// String prints a message for logs, e.g. [Marker F2->L snap=1 epoch=0].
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
		return fmt.Sprintf("[Unknown type=%d %s->%s]", m.Type, m.From, m.To)
	}
}
