package harness

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// not a real test: child process for the tests below
func TestHelperProcess(t *testing.T) {
	if os.Getenv("HARNESS_HELPER") != "1" {
		return
	}
	for i := 0; ; i++ {
		fmt.Println("tick", i)
		time.Sleep(10 * time.Millisecond)
	}
}

func helperProc(t *testing.T) *Proc {
	t.Helper()
	os.Setenv("HARNESS_HELPER", "1")
	t.Cleanup(func() { os.Unsetenv("HARNESS_HELPER") })
	p := &Proc{
		Name:    "helper",
		Path:    os.Args[0],
		Args:    []string{"-test.run=^TestHelperProcess$"},
		LogPath: filepath.Join(t.TempDir(), "helper.log"),
	}
	t.Cleanup(func() { p.Kill() })
	return p
}

func ticks(t *testing.T, p *Proc) int {
	t.Helper()
	b, err := os.ReadFile(p.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(b), "tick")
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestProcKillPauseResumeRestart(t *testing.T) {
	p := helperProc(t)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	if err := p.Start(); err == nil {
		t.Fatal("second Start while running succeeded")
	}
	waitFor(t, "first ticks", func() bool { return ticks(t, p) > 3 })

	// pause: output stops, still alive
	if err := p.Pause(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // let in-flight writes land
	before := ticks(t, p)
	time.Sleep(150 * time.Millisecond)
	if after := ticks(t, p); after != before {
		t.Fatalf("paused process kept running: %d -> %d ticks", before, after)
	}
	if !p.Running() || !p.Paused() {
		t.Fatalf("paused process: running=%v paused=%v", p.Running(), p.Paused())
	}

	// resume
	if err := p.Resume(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "ticks after resume", func() bool { return ticks(t, p) > before+3 })

	// kill
	if err := p.Kill(); err != nil {
		t.Fatal(err)
	}
	if p.Running() {
		t.Fatal("killed process still running")
	}
	if err := p.Pause(); err != ErrNotRunning {
		t.Fatalf("Pause after kill: %v, want ErrNotRunning", err)
	}

	// restart appends to the same log
	if err := p.Restart(); err != nil {
		t.Fatal(err)
	}
	if p.Starts() != 2 {
		t.Fatalf("Starts=%d, want 2", p.Starts())
	}
	n := ticks(t, p)
	waitFor(t, "ticks after restart", func() bool { return ticks(t, p) > n+3 })

	// killing a paused process works too
	p.Pause()
	if err := p.Kill(); err != nil {
		t.Fatal(err)
	}
}

func TestProcStop(t *testing.T) {
	p := helperProc(t)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	p.Pause()
	if err := p.Stop(time.Second); err != nil {
		t.Fatal(err)
	}
	if p.Running() {
		t.Fatal("still running after Stop")
	}
	if err := p.Stop(time.Second); err != nil {
		t.Fatalf("Stop on stopped process: %v", err)
	}
}
