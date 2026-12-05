package messaging

import (
	"bytes"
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
	Epoch        uint64
	State        []byte                // from GetState
	ChannelState map[NodeID][]*Message // recorded in-flight messages, by sender
	Sent         map[NodeID]uint64     // last seq sent per channel
	Received     map[NodeID]uint64     // last seq received per channel
}

// snapshotState is a snapshot in progress, in memory only.
type snapshotState struct {
	rec       *SnapshotRecord
	recording map[NodeID]bool
	waiting   int
}

// handleControl handles a control message for Recv and Poll.
func (n *Node) handleControl(m *Message) {
	if n.app == nil {
		log.Printf("%s: ignoring %v (no app)", n.id, m)
		return
	}
	switch m.Type {
	case MsgSnapshotStart, MsgMarker:
		if n.restarted {
			// joining a snapshot started before the crash would mix fresh state into it
			log.Printf("%s: restarted, ignoring %v until rolled back", n.id, m)
			return
		}
		var from NodeID // empty for a start: every incoming channel is recorded
		if m.Type == MsgMarker {
			from = m.From
		}
		switch {
		case n.snap != nil && m.SnapshotID == n.snap.rec.SnapshotID:
			if m.Type == MsgMarker {
				n.markerArrived(m.From)
			}
		case m.SnapshotID > n.lastSnapID:
			// the coordinator gave up on any older one still in progress
			if n.snap != nil {
				log.Printf("%s: dropping snapshot %d, snapshot %d started", n.id, n.snap.rec.SnapshotID, m.SnapshotID)
				n.snap = nil
			}
			n.saveAndSendMarkers(m.SnapshotID, from)
		default:
			log.Printf("%s: ignoring %v (snapshot %d already handled)", n.id, m, m.SnapshotID)
		}
	case MsgRollback:
		n.rollback(m)
	default:
		log.Printf("%s: unexpected message: %v", n.id, m)
	}
}

// rollback restores snapshot m.SnapshotID, moves to epoch m.Epoch and queues
// the messages to replay.
func (n *Node) rollback(m *Message) {
	if m.Epoch <= n.currentEpoch() {
		return // already done
	}
	rec := &SnapshotRecord{} // snapshot 0 is the initial state
	if m.SnapshotID != 0 {
		var err error
		if rec, err = LoadSnapshot(n.cfg.SnapshotDir, m.SnapshotID, n.id); err != nil {
			log.Printf("%s: rollback to snapshot %d: %v", n.id, m.SnapshotID, err)
			return
		}
	}

	n.app.RestoreState(rec.State)
	n.recvSeq = copyMap(rec.Received) // copyMap, not maps.Clone: nil would panic
	n.restoreSent(rec.Sent)
	n.snap = nil
	n.SetEpoch(m.Epoch)
	n.restarted = false

	// in-flight messages first: they were sent before anything a peer sends after
	// its own rollback. they count as the new epoch, or accept would drop them
	n.queued = nil
	for _, msgs := range rec.ChannelState {
		for _, im := range msgs {
			im.Epoch = m.Epoch
			n.queued = append(n.queued, im)
		}
	}
	// then held messages of this epoch; older are dropped, newer stay held
	var still []*Message
	for _, hm := range n.held {
		switch {
		case hm.Epoch == m.Epoch:
			n.queued = append(n.queued, hm)
		case hm.Epoch > m.Epoch:
			still = append(still, hm)
		}
	}
	n.held = still

	log.Printf("%s: rolled back to snapshot %d, now epoch %d, replaying %d messages",
		n.id, m.SnapshotID, m.Epoch, len(n.queued))
}

// SetEpoch sets the epoch stamped on sent messages; the coordinator uses it too.
func (n *Node) SetEpoch(e uint64) {
	n.mu.Lock()
	n.epoch = e
	n.mu.Unlock()
}

// restoreSent sets the send counts back, locking in the same order as sendState.
func (n *Node) restoreSent(sent map[NodeID]uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for p, pc := range n.out {
		pc.mu.Lock()
		pc.seq = sent[p]
		pc.mu.Unlock()
	}
}

// saveAndSendMarkers saves state, records every incoming channel but from's,
// whose marker started it, and sends markers.
func (n *Node) saveAndSendMarkers(id uint64, from NodeID) {
	n.lastSnapID = id
	sent, epoch := n.sendState()
	rec := &SnapshotRecord{
		SnapshotID:   id,
		Node:         n.id,
		Epoch:        epoch,
		State:        n.app.GetState(),
		ChannelState: make(map[NodeID][]*Message),
		Sent:         sent,
		Received:     copyMap(n.recvSeq),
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

	// no marker will come to finish it
	if s.waiting == 0 {
		n.finishSnapshot()
	}
}

// recordIfNeeded records a message that arrived after we saved our state but
// before the sender's marker.
func (n *Node) recordIfNeeded(m *Message) {
	if n.snap != nil && n.snap.recording[m.From] {
		n.snap.rec.ChannelState[m.From] = append(n.snap.rec.ChannelState[m.From], m)
	}
}

// markerArrived stops recording from's channel; the last marker finishes.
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

// finishSnapshot writes to disk first, then notifies the coordinator.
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

// writeSnapshot writes rec so a crash leaves the whole file or none.
func writeSnapshot(dir string, rec *SnapshotRecord) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(rec); err != nil {
		return err
	}
	return WriteFileAtomic(snapshotPath(dir, rec.SnapshotID, rec.Node), b.Bytes())
}

// WriteFileAtomic writes a synced temp file, renames it over path and syncs
// the directory, so a crash leaves the file complete or absent.
func WriteFileAtomic(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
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

// sendState returns a copy of the send counts and the epoch.
func (n *Node) sendState() (map[NodeID]uint64, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sent := make(map[NodeID]uint64, len(n.out))
	for p, pc := range n.out {
		pc.mu.Lock()
		sent[p] = pc.seq
		pc.mu.Unlock()
	}
	return sent, n.epoch
}

func copyMap(m map[NodeID]uint64) map[NodeID]uint64 {
	c := make(map[NodeID]uint64, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}
