package harness

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"p3/cluster"
	"p3/messaging"
	"p3/pipeline"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "p3-bin-")
	if err != nil {
		panic(err)
	}
	Bin = filepath.Join(dir, "p3")
	build := exec.Command("go", "build", "-race", "-o", Bin, "./cmd/p3")
	build.Dir = ".."
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build p3: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func config(numTxns uint64) cluster.Config {
	return cluster.Config{
		Params:            pipeline.Params{Seed: 1, NumTxns: numTxns, Accounts: 40, Window: 20, Threshold: 2},
		SnapshotInterval:  50 * time.Millisecond,
		SnapshotTimeout:   2 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  300 * time.Millisecond,
	}
}

// checkRun waits for the ledger and checks it matches a failure-free run (S4)
// and every complete snapshot is consistent (S1) with one epoch per snapshot,
// never going back (S3). without failures, no crash may be reported; with
// them, every rollback must target a complete snapshot (S2).
func checkRun(t *testing.T, c *Cluster, failures bool) []map[messaging.NodeID]*messaging.SnapshotRecord {
	t.Helper()
	got := c.WaitLedger(20 * time.Second)
	if want := pipeline.Expected(c.Cfg.Params); !reflect.DeepEqual(got, want) {
		t.Errorf("ledger applied=%d flagged=%d, want applied=%d flagged=%d",
			got.Applied, got.Flagged, want.Applied, want.Flagged)
	}
	var checked []map[messaging.NodeID]*messaging.SnapshotRecord
	var epoch uint64
	for _, l := range c.coordLog() { // only complete snapshots: abandoned ones may be half-written
		var id uint64
		if _, err := fmt.Sscanf(l.text, "snapshot %d complete", &id); err != nil {
			continue
		}
		snaps := c.Snapshot(id)
		if snaps == nil {
			t.Errorf("snapshot %d is complete but a part is missing (S2)", id)
			continue
		}
		if err := CheckS1(snaps); err != nil {
			t.Errorf("snapshot %d: %v", id, err)
		}
		for n, s := range snaps {
			if s.Epoch < epoch || s.Epoch != snaps[pipeline.Source].Epoch {
				t.Errorf("snapshot %d: %s has epoch %d, after epoch %d (S3)", id, n, s.Epoch, epoch)
			}
		}
		epoch = snaps[pipeline.Source].Epoch
		checked = append(checked, snaps)
	}
	for _, l := range c.coordLog() {
		var to, e uint64
		if _, err := fmt.Sscanf(l.text, "rollback to snapshot %d, epoch %d", &to, &e); err == nil && to > 0 && c.Snapshot(to) == nil {
			t.Errorf("%s: not a complete snapshot (S2)", l.text)
		}
		if !failures && strings.HasPrefix(l.text, "crash") {
			t.Errorf("false crash detection: %s", l.text)
		}
	}
	t.Logf("checked %d snapshots", len(checked))
	return checked
}

func TestHeavyLoad(t *testing.T) {
	c := Start(t, config(100000), nil)
	if n := len(checkRun(t, c, false)); n < 5 {
		t.Errorf("only %d snapshots under load, want >= 5", n)
	}
}

// delaying one checker's link to the ledger leaves messages in flight during snapshots
func TestSlowLink(t *testing.T) {
	c := Start(t, config(50000), map[Link]time.Duration{{pipeline.Fraud2, pipeline.Ledger}: 40 * time.Millisecond})
	inFlight := 0
	for _, snaps := range checkRun(t, c, false) {
		if len(snaps[pipeline.Ledger].ChannelState[pipeline.Fraud2]) > 0 {
			inFlight++
		}
	}
	if inFlight == 0 {
		t.Error("no snapshot recorded messages in flight on F2->L")
	}
}

// killed, paused and slow nodes are detected within the timeout plus one
// interval (S5), and snapshots resume once they are back
func TestCrashDetection(t *testing.T) {
	c := Start(t, config(1000), map[Link]time.Duration{{pipeline.Ledger, pipeline.CoordID}: 0})
	c.WaitComplete(1, 5*time.Second)
	limit := c.Cfg.HeartbeatTimeout + c.Cfg.HeartbeatInterval + 100*time.Millisecond // slack for -race

	detect := func(id messaging.NodeID, fault, undo func()) {
		t.Helper()
		start := time.Now()
		fault()
		if took := c.WaitLog("crash "+string(id), start, 3*time.Second).Sub(start); took > limit {
			t.Errorf("%s detected after %v, limit %v", id, took, limit)
		}
		start = time.Now()
		undo()
		c.WaitLog("recovered "+string(id), start, 3*time.Second)
	}
	for _, id := range pipeline.Nodes {
		detect(id, func() { c.Kill(id) }, func() { c.Run(id) })
	}
	detect(pipeline.Fraud2, func() { c.Pause(pipeline.Fraud2) }, func() { c.Resume(pipeline.Fraud2) })
	detect(pipeline.Ledger,
		func() { c.Delay(pipeline.Ledger, pipeline.CoordID, 2*c.Cfg.HeartbeatTimeout) },
		func() { c.Delay(pipeline.Ledger, pipeline.CoordID, 0) })

	c.WaitComplete(c.State().LatestComplete+1, 5*time.Second)
}

// T3: kill each node right after a snapshot completes; after every rollback the
// run still ends with the failure-free ledger (S4) and keeps going (S6)
func TestKillBetweenSnapshots(t *testing.T) {
	c := Start(t, config(200000), nil)
	for _, id := range pipeline.Nodes {
		c.WaitComplete(c.State().LatestComplete+1, 10*time.Second)
		start := time.Now()
		c.Kill(id)
		c.WaitLog("crash "+string(id), start, 3*time.Second)
		c.Run(id)
		c.WaitLog("rollback complete", start, 10*time.Second)
	}
	checkRun(t, c, true)
}

// T7: a paused node is wrongly taken for crashed; the extra rollback is harmless
func TestPausedNode(t *testing.T) {
	c := Start(t, config(200000), nil)
	c.WaitComplete(2, 10*time.Second)
	start := time.Now()
	c.Pause(pipeline.Fraud2)
	c.WaitLog("crash F2", start, 3*time.Second)
	c.Resume(pipeline.Fraud2)
	c.WaitLog("rollback complete", start, 10*time.Second)
	checkRun(t, c, true)
}

// T4: kill a node while a snapshot is being taken. a slow link keeps the
// snapshot open; it must be abandoned and never used for the rollback (S2)
func TestKillDuringSnapshot(t *testing.T) {
	c := Start(t, config(200000), map[Link]time.Duration{{pipeline.Fraud2, pipeline.Ledger}: 0})
	c.WaitComplete(2, 10*time.Second)
	c.Delay(pipeline.Fraud2, pipeline.Ledger, time.Second) // L waits for F2's marker
	start := time.Now()
	open := c.State().LastStarted + 1
	c.WaitLog(fmt.Sprintf("snapshot %d started", open), start, 5*time.Second)
	c.Kill(pipeline.Fraud1)
	c.WaitLog(fmt.Sprintf("snapshot %d abandoned", open), start, 3*time.Second)
	c.Delay(pipeline.Fraud2, pipeline.Ledger, 0)
	c.Run(pipeline.Fraud1)
	c.WaitLog("rollback complete", start, 10*time.Second)
	if c.Logged(pipeline.CoordID, fmt.Sprintf("rollback to snapshot %d,", open)) {
		t.Errorf("rolled back to abandoned snapshot %d", open)
	}
	checkRun(t, c, true)
}

// T5: kill a node during a rollback. a slow link keeps the rollback open; the
// coordinator must start a newer one once the node is back (S3)
func TestKillDuringRollback(t *testing.T) {
	c := Start(t, config(200000), map[Link]time.Duration{{pipeline.CoordID, pipeline.Ledger}: 0})
	c.WaitComplete(2, 10*time.Second)
	c.Delay(pipeline.CoordID, pipeline.Ledger, 500*time.Millisecond) // L gets the rollback late
	start := time.Now()
	c.Kill(pipeline.Fraud1)
	c.WaitLog("crash F1", start, 3*time.Second)
	c.Run(pipeline.Fraud1)
	c.WaitLog("rollback to", start, 3*time.Second)
	first := c.State().Epoch
	c.Kill(pipeline.Fraud2)
	c.WaitLog("crash F2", start, 3*time.Second)
	c.Delay(pipeline.CoordID, pipeline.Ledger, 0)
	c.Run(pipeline.Fraud2)
	c.WaitLog(fmt.Sprintf("rollback complete, epoch %d", first+1), start, 10*time.Second)
	if c.Logged(pipeline.CoordID, fmt.Sprintf("rollback complete, epoch %d\n", first)) {
		t.Errorf("rollback to epoch %d completed although F2 crashed during it", first)
	}
	checkRun(t, c, true)
}

// T6: messages sent before a rollback arrive after it, on a slow link; the
// ledger must drop them (S3) and still end correct (S4)
func TestOldMessageAfterRollback(t *testing.T) {
	c := Start(t, config(200000), map[Link]time.Duration{{pipeline.Fraud1, pipeline.Ledger}: 0})
	c.WaitComplete(2, 10*time.Second)
	c.Delay(pipeline.Fraud1, pipeline.Ledger, time.Second)
	start := time.Now()
	c.Kill(pipeline.Fraud2)
	c.WaitLog("crash F2", start, 3*time.Second)
	c.Run(pipeline.Fraud2)
	c.WaitLog("rollback complete", start, 10*time.Second)
	time.Sleep(1200 * time.Millisecond) // the delayed old-epoch messages arrive now
	c.Delay(pipeline.Fraud1, pipeline.Ledger, 0)
	if !c.Logged(pipeline.Ledger, "from old epoch") {
		t.Error("the ledger never dropped an old-epoch message")
	}
	checkRun(t, c, true)
}

// T8: kill the coordinator between snapshots and during a rollback (a slow
// link keeps L behind); it resumes from disk, finishes the rollback and never
// reuses a snapshot id
func TestKillCoordinator(t *testing.T) {
	c := Start(t, config(200000), map[Link]time.Duration{{pipeline.CoordID, pipeline.Ledger}: 0})
	c.WaitComplete(2, 10*time.Second)
	c.Kill(pipeline.CoordID)
	before := c.State()
	c.Run(pipeline.CoordID)
	c.WaitComplete(before.LatestComplete+1, 10*time.Second)

	c.Delay(pipeline.CoordID, pipeline.Ledger, time.Second) // L gets the rollback late
	start := time.Now()
	c.Kill(pipeline.Fraud1)
	c.WaitLog("crash F1", start, 3*time.Second)
	c.Run(pipeline.Fraud1)
	c.WaitLog("rollback to", start, 3*time.Second)
	c.Kill(pipeline.CoordID)
	restarted := time.Now()
	c.Run(pipeline.CoordID)
	c.WaitLog("rollback complete", restarted, 10*time.Second) // finished by the new coordinator
	c.Delay(pipeline.CoordID, pipeline.Ledger, 0)
	c.WaitComplete(c.State().LatestComplete+1, 10*time.Second)
	if after := c.State(); after.LastStarted <= before.LastStarted {
		t.Errorf("snapshot ids reused: %+v then %+v", before, after)
	}
	checkRun(t, c, true)
}

// a node restarts while the coordinator is down: the restarted coordinator must
// notice it from the saved start time and roll every node back, not just that one
func TestRestartWhileCoordinatorDown(t *testing.T) {
	c := Start(t, config(200000), nil)
	c.WaitComplete(2, 10*time.Second)
	c.Kill(pipeline.CoordID)
	c.Kill(pipeline.Fraud2)
	c.Run(pipeline.Fraud2)
	start := time.Now()
	c.Run(pipeline.CoordID)
	c.WaitLog("restart F2", start, 5*time.Second)
	c.WaitLog("rollback complete", start, 10*time.Second)
	checkRun(t, c, true)
}

var (
	runs = flag.Int("runs", 5, "random runs for TestRandom (100 in the proposal)")
	seed = flag.Int64("seed", 0, "if set, TestRandom runs only this seed")
)

// T9: random runs mixing the faults above: kill or pause a node, slow a link,
// kill the coordinator (sometimes with a node while it is down). each run's
// faults come from its seed, so a failing run is repeated with -seed
func TestRandom(t *testing.T) {
	seeds := []int64{*seed}
	if *seed == 0 {
		seeds = nil
		for s := int64(1); s <= int64(*runs); s++ {
			seeds = append(seeds, s)
		}
	}
	for _, s := range seeds {
		t.Run(fmt.Sprintf("seed=%d", s), func(t *testing.T) { randomRun(t, s) })
	}
}

func randomRun(t *testing.T, s int64) {
	r := rand.New(rand.NewPCG(uint64(s), 0))
	links := []Link{{pipeline.Fraud1, pipeline.Ledger}, {pipeline.Fraud2, pipeline.Ledger}, {pipeline.CoordID, pipeline.Ledger}}
	delays := map[Link]time.Duration{}
	for _, l := range links {
		delays[l] = 0
	}
	c := Start(t, config(400000), delays)
	ms := func(lo, hi int) time.Duration { return time.Duration(lo+r.IntN(hi-lo)) * time.Millisecond }
	node := func() messaging.NodeID { return pipeline.Nodes[r.IntN(len(pipeline.Nodes))] }

	for i := 0; i < 3; i++ {
		c.WaitComplete(c.State().LatestComplete+1, 20*time.Second)
		time.Sleep(ms(0, 300)) // so faults land at different points of the protocol
		switch r.IntN(4) {
		case 0:
			id := node()
			t.Logf("kill %s", id)
			c.Kill(id)
			time.Sleep(ms(0, 600))
			c.Run(id)
		case 1:
			id := node()
			d := ms(100, 800) // detected only if longer than the heartbeat timeout
			t.Logf("pause %s for %v", id, d)
			c.Pause(id)
			time.Sleep(d)
			c.Resume(id)
		case 2:
			l, d := links[r.IntN(len(links))], ms(100, 1000)
			t.Logf("delay %s->%s by %v", l.From, l.To, d)
			c.Delay(l.From, l.To, d)
			time.Sleep(ms(200, 1000))
			c.Delay(l.From, l.To, 0)
		case 3:
			t.Logf("kill the coordinator")
			c.Kill(pipeline.CoordID)
			if r.IntN(2) == 0 {
				id := node()
				t.Logf("kill and restart %s while it is down", id)
				c.Kill(id)
				c.Run(id)
			}
			time.Sleep(ms(0, 600))
			c.Run(pipeline.CoordID)
		}
	}
	checkRun(t, c, true)
}

// TestDemo kills a fraud checker and narrates the crash, the rollback and the
// final ledger from the coordinator's log. run with go test -run Demo -v
func TestDemo(t *testing.T) {
	var c *Cluster
	start, shown := time.Now(), 0
	say := func(at time.Time, text string) {
		if testing.Verbose() {
			fmt.Printf("%6.2fs  %s\n", at.Sub(start).Seconds(), text)
		}
	}
	show := func() { // coordinator lines logged since the last call
		lines := c.coordLog()
		for _, l := range lines[shown:] {
			say(l.at, l.text)
		}
		shown = len(lines)
	}
	cfg := config(200000)
	cfg.SnapshotInterval = 200 * time.Millisecond
	c = Start(t, cfg, nil)
	say(start, "demo: source, two fraud checkers, ledger and coordinator, each its own process")

	c.WaitComplete(2, 10*time.Second)
	show()
	killed := time.Now()
	say(killed, "demo: killing F1")
	c.Kill(pipeline.Fraud1)
	detected := c.WaitLog("crash F1", killed, 3*time.Second)
	show()
	say(detected, fmt.Sprintf("demo: crash detected %v after the kill", detected.Sub(killed).Round(time.Millisecond)))

	say(time.Now(), "demo: restarting F1")
	c.Run(pipeline.Fraud1)
	c.WaitLog("rollback complete", killed, 10*time.Second)
	c.WaitComplete(c.State().LatestComplete+1, 10*time.Second)
	show()

	checkRun(t, c, true)
	if got := c.WaitLedger(time.Second); !t.Failed() {
		say(time.Now(), fmt.Sprintf("demo: ledger has %d applied and %d flagged, same as a run without failures",
			got.Applied, got.Flagged))
	}
}

// the checker must reject broken snapshots, or the tests above prove nothing
func TestCheckS1(t *testing.T) {
	msgs := func(seqs ...uint64) []*messaging.Message {
		var out []*messaging.Message
		for _, s := range seqs {
			out = append(out, &messaging.Message{Type: messaging.MsgApp, From: "A", To: "B", Seq: s})
		}
		return out
	}
	// A sent 5 to B; B received 3, so 4 and 5 are in flight
	snap := func(received uint64, inFlight []*messaging.Message) map[messaging.NodeID]*messaging.SnapshotRecord {
		return map[messaging.NodeID]*messaging.SnapshotRecord{
			"A": {Node: "A", Sent: map[messaging.NodeID]uint64{"B": 5}},
			"B": {Node: "B", Received: map[messaging.NodeID]uint64{"A": received},
				ChannelState: map[messaging.NodeID][]*messaging.Message{"A": inFlight}},
		}
	}
	if err := CheckS1(snap(3, msgs(4, 5))); err != nil {
		t.Fatalf("valid snapshot rejected: %v", err)
	}
	for name, s := range map[string]map[messaging.NodeID]*messaging.SnapshotRecord{
		"lost message":        snap(3, msgs(4)),
		"counted twice":       snap(4, msgs(4, 5)),
		"received, not sent":  snap(6, nil),
		"wrong message order": snap(3, msgs(5, 4)),
	} {
		if CheckS1(s) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
