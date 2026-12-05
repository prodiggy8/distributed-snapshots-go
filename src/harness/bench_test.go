package harness

import (
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"p3/cluster"
	"p3/pipeline"
)

// The pipeline benchmarks take minutes, so they only run when asked to:
//
//	go test ./harness -run TestPipelineBenchmarks -runs 5 -timeout 60m -v
var runs = flag.Int("runs", 0, "how many times to repeat each pipeline benchmark (0 skips them)")

const (
	benchCSV  = "../../docs/benchmarks/pipeline.csv"
	benchTxns = 3_000_000
	never     = time.Hour // a snapshot interval longer than any run: snapshots off
)

var benchIntervals = []time.Duration{50 * time.Millisecond, 100 * time.Millisecond,
	200 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second}

// TestPipelineBenchmarks measures the pipeline for each snapshot interval and
// writes one csv row per run. docs/benchmarks/plot.py turns them into medians and plots.
func TestPipelineBenchmarks(t *testing.T) {
	if *runs == 0 {
		t.Skip("pass -runs 5 to run the benchmarks")
	}
	// the other tests use a -race build, which is far slower
	raceBin := Bin
	Bin = filepath.Join(t.TempDir(), "p3")
	defer func() { Bin = raceBin }()
	build := exec.Command("go", "build", "-o", Bin, "./cmd/p3")
	build.Dir = ".."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build p3: %v\n%s", err, out)
	}

	rows := [][]string{{"interval_ms", "run", "txns_per_s", "off_txns_per_s", "snapshot_ms", "snapshot_bytes", "wasted_txns", "recovery_ms"}}
	for run := range *runs {
		for _, interval := range benchIntervals {
			// a cell stays empty if its measurement failed
			row := []string{fmt.Sprint(interval.Milliseconds()), fmt.Sprint(run), "", "", "", "", "", ""}
			name := fmt.Sprintf("interval=%s/run=%d", row[0], run)
			on := func() {
				t.Run("on/"+name, func(t *testing.T) {
					rate, ms, size := benchLoad(t, interval)
					row[2], row[4], row[5] = fmt.Sprintf("%.0f", rate), fmt.Sprintf("%.2f", ms), fmt.Sprintf("%.0f", size)
				})
			}
			off := func() {
				t.Run("off/"+name, func(t *testing.T) {
					rate, _, _ := benchLoad(t, never)
					row[3] = fmt.Sprintf("%.0f", rate)
				})
			}
			// a laptop gets slower as it heats up, so each run is compared with a run
			// without snapshots right next to it, and they take turns going first
			if run%2 == 0 {
				off()
				on()
			} else {
				on()
				off()
			}
			t.Run("crash/"+name, func(t *testing.T) {
				// spread the kills evenly over the time between two snapshots
				phase := (float64(run) + 0.5) / float64(*runs)
				wasted, recovery := benchCrash(t, interval, phase)
				row[6], row[7] = fmt.Sprint(wasted), fmt.Sprint(recovery.Milliseconds())
			})
			t.Log(strings.Join(row, ","))
			rows = append(rows, row)
		}
	}
	if err := os.MkdirAll(filepath.Dir(benchCSV), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(benchCSV)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := csv.NewWriter(f).WriteAll(rows); err != nil {
		t.Fatal(err)
	}
}

func benchConfig(txns uint64, interval time.Duration) cluster.Config {
	cfg := config(txns)
	cfg.SnapshotInterval = interval
	return cfg
}

// benchLoad runs without failures. it returns the ledger's throughput and the
// median time and size on disk of the run's snapshots.
func benchLoad(t *testing.T, interval time.Duration) (rate, snapshotMs, snapshotBytes float64) {
	c := Start(t, benchConfig(benchTxns, interval), nil)
	if got := c.WaitLedger(2 * time.Minute); !reflect.DeepEqual(got, pipeline.Expected(c.Cfg.Params)) {
		t.Error("the ledger differs from a failure-free run")
	}
	rate = throughput(c.progress())

	started := map[uint64]time.Time{}
	var times, sizes []float64
	for _, l := range c.coordLog() {
		var id uint64
		var event string
		if _, err := fmt.Sscanf(l.text, "snapshot %d %s", &id, &event); err != nil {
			continue
		}
		switch event {
		case "started":
			started[id] = l.at
		case "complete":
			times = append(times, float64(l.at.Sub(started[id]).Microseconds())/1000)
			files, _ := filepath.Glob(filepath.Join(c.Cfg.Dir, "*", fmt.Sprintf("snap-%d-*.gob", id)))
			var size int64
			for _, f := range files {
				if st, err := os.Stat(f); err == nil {
					size += st.Size()
				}
			}
			sizes = append(sizes, float64(size))
		}
	}
	if interval == never {
		return rate, 0, 0
	}
	if len(times) == 0 {
		t.Fatal("no snapshot completed")
	}
	return rate, median(times), median(sizes)
}

// benchCrash kills F1 under load and restarts it once the crash is detected.
// wasted is how many transactions the ledger had recorded and must record again;
// recovery is the time from the kill until throughput is back to 90% of what it was.
func benchCrash(t *testing.T, interval time.Duration, phase float64) (wasted uint64, recovery time.Duration) {
	c := Start(t, benchConfig(1<<40, interval), nil) // never finishes: the test kills it
	time.Sleep(time.Second)                          // throughput before the crash
	c.WaitComplete(c.State().LatestComplete+1, 10*time.Second)
	time.Sleep(time.Duration(phase * float64(interval)))

	killed := time.Now()
	c.Kill(pipeline.Fraud1)
	c.WaitLog("crash F1", killed, 5*time.Second)
	c.Run(pipeline.Fraud1)
	c.WaitLog("rollback complete", killed, 20*time.Second)
	time.Sleep(2 * time.Second) // throughput after it

	var restored time.Time
	for _, l := range c.readLog(pipeline.Ledger) {
		var from, to uint64
		if _, err := fmt.Sscanf(l.text, "restored from %d to %d", &from, &to); err == nil {
			wasted += from - to
			restored = l.at
		}
	}
	if restored.IsZero() {
		t.Fatal("the ledger never rolled back")
	}
	var before, after []mark
	for _, m := range c.progress() {
		if m.at.Before(killed) {
			before = append(before, m)
		} else if m.at.After(restored) {
			after = append(after, m)
		}
	}
	const window = 10 // marks, i.e. 100k transactions
	normal := throughput(before)
	for i := 0; i+window < len(after); i++ {
		if throughput(after[i:i+window+1]) >= 0.9*normal {
			return wasted, after[i].at.Sub(killed)
		}
	}
	t.Fatalf("throughput did not return to 90%% of %.0f txns/s", normal)
	return
}

// mark is one progress line of the ledger: n transactions recorded at that time.
type mark struct {
	at time.Time
	n  uint64
}

func (c *Cluster) progress() []mark {
	var out []mark
	for _, l := range c.readLog(pipeline.Ledger) {
		var n uint64
		if _, err := fmt.Sscanf(l.text, "recorded %d", &n); err == nil {
			out = append(out, mark{l.at, n})
		}
	}
	return out
}

// throughput is in transactions per second, from the first mark to the last,
// so it leaves out the time the processes take to start.
func throughput(m []mark) float64 {
	if len(m) < 2 {
		return 0
	}
	first, last := m[0], m[len(m)-1]
	return float64(last.n-first.n) / last.at.Sub(first.at).Seconds()
}

func median(v []float64) float64 {
	slices.Sort(v)
	return v[len(v)/2]
}
