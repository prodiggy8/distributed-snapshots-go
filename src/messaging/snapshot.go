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
	Epoch        uint64                // Epoch at save time.
	State        []byte                // Result of GetState at save time.
	ChannelState map[NodeID][]*Message // Recorded messages for each incoming channel, keyed by sender.
	Sent         map[NodeID]uint64     // At save time, app messages sent on me -> peer (= last Seq sent).
	Received     map[NodeID]uint64     // At save time, app messages received on peer -> me (= last Seq received).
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
	case MsgSnapshotStart, MsgMarker:
		if n.restarted {
			// Joining a snapshot started before the crash would mix this fresh
			// state into it. The rollback that follows a restart clears this.
			log.Printf("%s: restarted, ignoring %v until rolled back", n.id, m)
			return
		}
		var from NodeID // Empty for a start message: every incoming channel is recorded.
		if m.Type == MsgMarker {
			from = m.From
		}
		switch {
		case n.snap != nil && m.SnapshotID == n.snap.rec.SnapshotID:
			if m.Type == MsgMarker {
				n.markerArrived(m.From)
			}
		case m.SnapshotID > n.lastSnapID:
			// A newer snapshot. If an older one is still in progress, the coordinator has
			// given up on it (timeout), so drop it without writing it to disk.
			if n.snap != nil {
				log.Printf("%s: dropping snapshot %d, snapshot %d started", n.id, n.snap.rec.SnapshotID, m.SnapshotID)
				n.snap = nil
			}
			n.saveAndSendMarkers(m.SnapshotID, from)
		default:
			// An older snapshot that is finished or was dropped: a late or duplicate message.
			log.Printf("%s: ignoring %v (snapshot %d already handled)", n.id, m, m.SnapshotID)
		}
	case MsgRollback:
		n.rollback(m)
	default:
		log.Printf("%s: unexpected message: %v", n.id, m)
	}
}

// rollback handles MsgRollback: it puts this node back into snapshot m.SnapshotID
// and moves it to epoch m.Epoch.
func (n *Node) rollback(m *Message) {
	if m.Epoch <= n.currentEpoch() {
		return // A duplicate or older rollback: already done.
	}
	rec := &SnapshotRecord{} // Snapshot 0 means the initial state: no counts, RestoreState(nil).
	if m.SnapshotID != 0 {
		var err error
		if rec, err = LoadSnapshot(n.cfg.SnapshotDir, m.SnapshotID, n.id); err != nil {
			log.Printf("%s: rollback to snapshot %d: %v", n.id, m.SnapshotID, err)
			return
		}
	}

	// 1. Application state, as it was when the snapshot was taken.
	n.app.RestoreState(rec.State)

	// 2. Send and receive counts, so sequence numbers line up again on every channel.
	n.recvSeq = copyMap(rec.Received)
	n.restoreSent(rec.Sent)

	// 3. Forget a snapshot in progress from before the rollback.
	n.snap = nil

	// 4. Enter the new epoch. From now on accept drops anything older.
	n.SetEpoch(m.Epoch)
	n.restarted = false

	// 5. Queue the recorded in-flight messages first: they were sent before the snapshot,
	// so they come before anything a peer sends after its own rollback. They count as
	// the new epoch, otherwise accept would drop them.
	n.queued = nil
	for _, msgs := range rec.ChannelState {
		for _, im := range msgs {
			im.Epoch = m.Epoch
			n.queued = append(n.queued, im)
		}
	}
	// Then held messages of this epoch. Older ones are dropped; newer ones stay held.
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

// SetEpoch changes the epoch under the lock, because SendMessage reads it.
// The coordinator calls it so its rollback messages carry the new epoch.
func (n *Node) SetEpoch(e uint64) {
	n.mu.Lock()
	n.epoch = e
	n.mu.Unlock()
}

// restoreSent sets each channel's send count back to the snapshot's value.
// Locks n.mu, then each pc.mu, in the same order as sendState.
func (n *Node) restoreSent(sent map[NodeID]uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for p, pc := range n.out {
		pc.mu.Lock()
		pc.seq = sent[p]
		pc.mu.Unlock()
	}
}

// saveAndSendMarkers starts this node's part of a snapshot: save the state, start recording
// incoming channels, and send a marker to every peer. from is the node whose marker started
// it: everything sent before that marker has already arrived, so its channel is not recorded.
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

	// With no other channel to wait for, no marker will arrive to finish the snapshot.
	if s.waiting == 0 {
		n.finishSnapshot()
	}
}

// recordIfNeeded saves a message that was in flight when the snapshot was taken:
// it arrived after this node saved its state, but before the sender's marker.
func (n *Node) recordIfNeeded(m *Message) {
	if n.snap != nil && n.snap.recording[m.From] {
		n.snap.rec.ChannelState[m.From] = append(n.snap.rec.ChannelState[m.From], m)
	}
}

// markerArrived stops recording the channel from this sender. The last marker finishes the snapshot.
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

// writeSnapshot writes rec so a crash leaves either the whole file or none.
func writeSnapshot(dir string, rec *SnapshotRecord) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(rec); err != nil {
		return err
	}
	return WriteFileAtomic(snapshotPath(dir, rec.SnapshotID, rec.Node), b.Bytes())
}

// WriteFileAtomic writes b to path so that after a crash, even of the machine,
// the file is either complete or absent: it writes a temp file, syncs it to disk,
// renames it over path (atomic), then syncs the directory so the rename survives.
// Snapshots and the coordinator's state both use it.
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

// sendState returns a copy of the send counts and the current epoch.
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
