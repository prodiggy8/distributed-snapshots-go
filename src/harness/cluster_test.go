package harness

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"p3/pipeline"
)

// built once per test run
var (
	buildOnce sync.Once
	binDir    string
	buildErrs = map[string]error{}
)

func buildAll() {
	var err error
	binDir, err = os.MkdirTemp("", "p3-harness-bin-")
	if err != nil {
		panic(err)
	}
	build := func(name, pkg string) {
		cmd := exec.Command("go", "build", "-race", "-o", filepath.Join(binDir, name), pkg)
		cmd.Dir = ".."
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErrs[name] = fmt.Errorf("%v\n%s", err, out)
		}
	}
	build("coordinator", "./cmd/coordinator")
	build("fakenode", "./harness/internal/fakenode")
	build("node", "./cmd/node")
}

func bin(t *testing.T, name string) string {
	t.Helper()
	buildOnce.Do(buildAll)
	if err := buildErrs[name]; err != nil {
		t.Fatalf("build %s: %v", name, err)
	}
	return filepath.Join(binDir, name)
}

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func baseConfig(t *testing.T) ClusterConfig {
	return ClusterConfig{
		Dir:               t.TempDir(),
		CoordBin:          bin(t, "coordinator"),
		Params:            pipeline.Params{Seed: 1, NumTxns: 1000, Accounts: 40, Window: 20, Threshold: 2},
		SnapshotInterval:  100 * time.Millisecond,
		SnapshotTimeout:   2 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		HeartbeatTimeout:  300 * time.Millisecond,
	}
}

func startCluster(t *testing.T, cfg ClusterConfig) *Cluster {
	t.Helper()
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
		if t.Failed() {
			t.Logf("run directory kept: %s", cfg.Dir)
			for _, p := range c.procs {
				if b, err := os.ReadFile(p.LogPath); err == nil {
					t.Logf("---- %s log (tail) ----\n%s", p.Name, tail(string(b), 30))
				}
			}
		}
	})
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	return c
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func waitComplete(t *testing.T, c *Cluster, atLeast uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		st, err := c.CoordState()
		if err == nil && st.LatestComplete >= atLeast {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("LatestComplete=%d after %v, want >= %d", st.LatestComplete, timeout, atLeast)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func fakeCluster(t *testing.T) *Cluster {
	cfg := baseConfig(t)
	cfg.NodeBin = bin(t, "fakenode")
	return startCluster(t, cfg)
}

func TestClusterPeriodicSnapshots(t *testing.T) {
	c := fakeCluster(t)
	waitComplete(t, c, 3, 5*time.Second)
	if evs, _ := c.CoordEvents(); len(evs) == 0 {
		t.Fatal("no coordinator events logged")
	}
}

// S5: detected within timeout + one interval, then seen recovering.
func TestClusterDetectsKilledNode(t *testing.T) {
	c := fakeCluster(t)
	waitComplete(t, c, 1, 5*time.Second)
	cfg := c.cfg

	for _, n := range pipeline.Nodes {
		killed := time.Now()
		if err := c.Proc(n).Kill(); err != nil {
			t.Fatal(err)
		}
		ev, err := c.WaitCoordEvent("CrashDetected node="+string(n)+" ", killed, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		limit := cfg.HeartbeatTimeout + cfg.HeartbeatInterval + 100*time.Millisecond // slack for -race
		if took := ev.Time.Sub(killed); took > limit {
			t.Errorf("%s: detection took %v, limit %v", n, took, limit)
		}

		restarted := time.Now()
		if err := c.Proc(n).Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.WaitCoordEvent("NodeRecovered node="+string(n)+" ", restarted, 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	// snapshots resume once everyone is back
	st, _ := c.CoordState()
	waitComplete(t, c, st.LatestComplete+1, 5*time.Second)
}

// paused node looks crashed (T7 setup)
func TestClusterDetectsPausedNode(t *testing.T) {
	c := fakeCluster(t)
	waitComplete(t, c, 1, 5*time.Second)
	paused := time.Now()
	if err := c.Proc(pipeline.Fraud2).Pause(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WaitCoordEvent("CrashDetected node=F2 ", paused, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	resumed := time.Now()
	c.Proc(pipeline.Fraud2).Resume()
	if _, err := c.WaitCoordEvent("NodeRecovered node=F2 ", resumed, 3*time.Second); err != nil {
		t.Fatal(err)
	}
}

// a slow link looks like a crash, which the failure model allows
func TestClusterSlowLinkLooksCrashed(t *testing.T) {
	c := fakeCluster(t)
	waitComplete(t, c, 1, 5*time.Second)
	slowed := time.Now()
	c.SetDelay(pipeline.Ledger, pipeline.CoordID, 2*c.cfg.HeartbeatTimeout)
	if _, err := c.WaitCoordEvent("CrashDetected node=L ", slowed, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	c.SetDelay(pipeline.Ledger, pipeline.CoordID, 0)
	if _, err := c.WaitCoordEvent("NodeRecovered node=L ", slowed, 3*time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestClusterCoordinatorRestart(t *testing.T) {
	c := fakeCluster(t)
	waitComplete(t, c, 2, 5*time.Second)
	coord := c.Proc(pipeline.CoordID)
	if err := coord.Kill(); err != nil {
		t.Fatal(err)
	}
	before, _ := c.CoordState()
	if err := coord.Start(); err != nil {
		t.Fatal(err)
	}
	waitComplete(t, c, before.LatestComplete+2, 5*time.Second)
	after, _ := c.CoordState()
	if after.LastStarted <= before.LastStarted {
		t.Fatalf("snapshot IDs reused after restart: %+v then %+v", before, after)
	}
}

// checkAllSnapshots runs S1 on every snapshot all nodes have a part of, and
// S3 for a run without rollbacks (epoch stays 0).
func checkAllSnapshots(t *testing.T, c *Cluster) map[uint64][]*LocalSnapshot {
	t.Helper()
	st, err := c.CoordState()
	if err != nil {
		t.Fatal(err)
	}
	if st.Epoch != 0 {
		t.Errorf("S3: epoch %d in a run without rollbacks", st.Epoch)
	}
	out := map[uint64][]*LocalSnapshot{}
	for id := uint64(1); id <= st.LastStarted; id++ {
		snaps, ok, err := c.LoadGlobalSnapshot(id)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			if id == st.LatestComplete {
				t.Errorf("S2: snapshot %d is marked complete but some node has no part of it", id)
			}
			continue
		}
		if err := CheckS1(pipeline.Nodes, snaps); err != nil {
			t.Errorf("snapshot %d: %v", id, err)
		}
		for _, s := range snaps {
			if s.Epoch != 0 {
				t.Errorf("S3: snapshot %d part from %s has epoch %d", id, s.Node, s.Epoch)
			}
		}
		out[id] = snaps
	}
	evs, _ := c.CoordEvents()
	for _, e := range evs {
		if strings.HasPrefix(e.Text, "CrashDetected") {
			t.Errorf("false crash detection in a failure-free run: %s", e.Text)
		}
	}
	t.Logf("checked %d of %d snapshots (latest complete %d)", len(out), st.LastStarted, st.LatestComplete)
	return out
}

func pipelineCluster(t *testing.T, tweak func(*ClusterConfig)) *Cluster {
	cfg := baseConfig(t)
	cfg.NodeBin = bin(t, "node")
	if tweak != nil {
		tweak(&cfg)
	}
	return startCluster(t, cfg)
}

// T1: no failures, many snapshots under load (S1, S3)
func TestT1ManySnapshotsHeavyLoad(t *testing.T) {
	c := pipelineCluster(t, func(cfg *ClusterConfig) {
		cfg.Params.NumTxns = 50000
		cfg.SnapshotInterval = 50 * time.Millisecond
	})
	t.Run("ledger", func(t *testing.T) { checkLedger(t, c) })
	t.Run("S1-S3", func(t *testing.T) {
		snaps := checkAllSnapshots(t, c)
		if len(snaps) < 5 {
			t.Errorf("only %d snapshots checked; want >= 5 under load", len(snaps))
		}
	})
}

func checkLedger(t *testing.T, c *Cluster) {
	t.Helper()
	got, err := c.WaitLedgerDone(60 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if want := pipeline.Expected(c.cfg.Params); !got.Equal(want) {
		t.Errorf("ledger applied=%d flagged=%d, want applied=%d flagged=%d",
			got.Applied, got.Flagged, want.Applied, want.Flagged)
	}
}

// T2: slow F2->L so L's channel state isn't empty (S1)
func TestT2SlowChannelGivesChannelState(t *testing.T) {
	c := pipelineCluster(t, func(cfg *ClusterConfig) {
		cfg.Params.NumTxns = 5000
		cfg.SourceRate = 2000
		cfg.SnapshotInterval = 100 * time.Millisecond
	})
	c.SetDelay(pipeline.Fraud2, pipeline.Ledger, 40*time.Millisecond)
	t.Run("ledger", func(t *testing.T) { checkLedger(t, c) })
	t.Run("S1", func(t *testing.T) {
		snaps := checkAllSnapshots(t, c)
		nonEmpty := 0
		for _, s := range snaps {
			if InTransit(s, pipeline.Fraud2, pipeline.Ledger) > 0 {
				nonEmpty++
			}
		}
		t.Logf("%d snapshots had F2->L channel state", nonEmpty)
		if nonEmpty == 0 {
			t.Errorf("no snapshot (of %d) recorded F2->L channel state", len(snaps))
		}
	})
}
