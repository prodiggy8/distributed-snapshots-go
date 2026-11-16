package messaging

import (
	"encoding/gob"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

// SnapshotRecord is everything one node writes to disk for one snapshot.
type SnapshotRecord struct {
	SnapshotID   uint64
	Node         NodeID
	State        []byte                // Result of GetState at save time.
	ChannelState map[NodeID][]*Message // Recorded messages for each incoming channel, keyed by sender.
	SentCount    map[NodeID]uint64     // At save time, app messages sent on me -> peer.
	RecvCount    map[NodeID]uint64     // At save time, app messages received on peer -> me.
}

// snapshotState is a snapshot in progress; it lives only in memory.
type snapshotState struct {
	rec       *SnapshotRecord
	recording map[NodeID]bool
	waiting   int
}

// handleControl handles control messages; called by Recv and Poll.
func (n *Node) handleControl(m *Message) {
	if n.app == nil {
		log.Printf("%s: ignoring %v (no app)", n.id, m)
		return
	}
	switch m.Type {
	case MsgSnapshotStart:
		if n.snap == nil {
			n.saveAndSendMarkers(m.SnapshotID, "") // R1
		}
	case MsgMarker:
		if n.snap == nil {
			n.saveAndSendMarkers(m.SnapshotID, m.From) // R2
		} else {
			n.markerArrived(m.From) // R4
		}
	default:
		log.Printf("%s: control message not handled yet: %v", n.id, m)
	}
}

// saveAndSendMarkers is what R1 and R2 have in common.
func (n *Node) saveAndSendMarkers(id uint64, from NodeID) {
	rec := &SnapshotRecord{
		SnapshotID:   id,
		Node:         n.id,
		State:        n.app.GetState(),
		ChannelState: make(map[NodeID][]*Message),
		SentCount:    n.copySendSeq(),
		RecvCount:    copyMap(n.recvSeq),
	}
	s := &snapshotState{rec: rec, recording: make(map[NodeID]bool)}

	for _, p := range n.appPeers {
		if p == from {
			continue
		}
		s.recording[p] = true
		s.waiting++
	}
	n.snap = s

	for _, p := range n.appPeers {
		if err := n.SendMessage(NewMarker(n.id, p, id)); err != nil {
			log.Printf("%s: send marker to %s: %v", n.id, p, err)
		}
	}

	if s.waiting == 0 {
		n.finishSnapshot()
	}
}

// recordIfNeeded is R3.
func (n *Node) recordIfNeeded(m *Message) {
	if n.snap != nil && n.snap.recording[m.From] {
		n.snap.rec.ChannelState[m.From] = append(n.snap.rec.ChannelState[m.From], m)
	}
}

// markerArrived is R4.
func (n *Node) markerArrived(from NodeID) {
	if !n.snap.recording[from] {
		return
	}
	n.snap.recording[from] = false
	n.snap.waiting--
	if n.snap.waiting == 0 {
		n.finishSnapshot()
	}
}

// finishSnapshot is R5: write to disk first, then notify the coordinator.
func (n *Node) finishSnapshot() {
	rec := n.snap.rec
	n.snap = nil
	if err := writeSnapshot(n.cfg.SnapshotDir, rec); err != nil {
		log.Printf("%s: write snapshot %d: %v", n.id, rec.SnapshotID, err)
		return
	}
	if n.cfg.CoordID != "" {
		if err := n.SendMessage(NewSnapshotDone(n.id, n.cfg.CoordID, rec.SnapshotID)); err != nil {
			log.Printf("%s: send done: %v", n.id, err)
		}
	}
}

func snapshotPath(dir string, id uint64, node NodeID) string {
	return filepath.Join(dir, fmt.Sprintf("snap-%d-%s.gob", id, node))
}

// writeSnapshot writes to a temp file and then renames it, so a crash mid-write leaves no partial file.
func writeSnapshot(dir string, rec *SnapshotRecord) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := snapshotPath(dir, rec.SnapshotID, rec.Node)
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := gob.NewEncoder(f).Encode(rec); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadSnapshot reads what a node saved for a given snapshot.
func LoadSnapshot(dir string, id uint64, node NodeID) (*SnapshotRecord, error) {
	f, err := os.Open(snapshotPath(dir, id, node))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rec := &SnapshotRecord{}
	if err := gob.NewDecoder(f).Decode(rec); err != nil {
		return nil, err
	}
	return rec, nil
}

func (n *Node) copySendSeq() map[NodeID]uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return copyMap(n.sendSeq)
}

func copyMap(m map[NodeID]uint64) map[NodeID]uint64 {
	c := make(map[NodeID]uint64, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}
