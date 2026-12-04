// package harness runs the cluster as separate processes and injects faults:
// kill, pause, restart, and delay on links that go through a proxy.
package harness

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"p3/cluster"
	"p3/coordinator"
	"p3/messaging"
	"p3/pipeline"
)

// Bin is the p3 binary; tests build it in TestMain.
var Bin string

type Link struct{ From, To messaging.NodeID }

type Cluster struct {
	t       *testing.T
	Cfg     cluster.Config
	procs   map[messaging.NodeID]*proc
	proxies map[Link]*proxy
}

type proc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// Start runs every process. links in delays go through a proxy, starting with
// that delay; Delay changes it later.
func Start(t *testing.T, cfg cluster.Config, delays map[Link]time.Duration) *Cluster {
	t.Helper()
	cfg.Dir = t.TempDir()
	cfg.Addrs = map[messaging.NodeID]string{}
	cfg.Via = map[messaging.NodeID]map[messaging.NodeID]string{}
	all := append([]messaging.NodeID{pipeline.CoordID}, pipeline.Nodes...)
	var held []net.Listener // held until all ports are picked, so none repeats
	for _, id := range all {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, ln)
		cfg.Addrs[id] = ln.Addr().String()
	}
	c := &Cluster{t: t, procs: map[messaging.NodeID]*proc{}, proxies: map[Link]*proxy{}}
	for l, d := range delays {
		p := newProxy(t, cfg.Addrs[l.To])
		p.delay.Store(int64(d))
		c.proxies[l] = p
		if cfg.Via[l.From] == nil {
			cfg.Via[l.From] = map[messaging.NodeID]string{}
		}
		cfg.Via[l.From][l.To] = p.ln.Addr().String()
	}
	c.Cfg = cfg
	b, _ := json.Marshal(cfg)
	if err := os.WriteFile(filepath.Join(cfg.Dir, "cluster.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, ln := range held {
		ln.Close()
	}
	t.Cleanup(func() {
		for id := range c.procs {
			c.Kill(id)
		}
		if t.Failed() {
			for _, id := range all {
				b, _ := os.ReadFile(c.logPath(id))
				t.Logf("---- %s log ----\n%s", id, b)
			}
		}
	})
	for _, id := range all {
		c.Run(id)
	}
	return c
}

func (c *Cluster) logPath(id messaging.NodeID) string {
	return filepath.Join(c.Cfg.Dir, string(id)+".log")
}

// Run starts (or restarts) a process; its output is appended to its log.
func (c *Cluster) Run(id messaging.NodeID) {
	f, err := os.OpenFile(c.logPath(id), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(Bin, "-id", string(id), "-config", filepath.Join(c.Cfg.Dir, "cluster.json"))
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() {
		cmd.Wait()
		f.Close()
		close(p.done)
	}()
	c.procs[id] = p
}

// Kill is a crash: the process loses its memory. it works on paused processes too.
func (c *Cluster) Kill(id messaging.NodeID) {
	p := c.procs[id]
	p.cmd.Process.Kill()
	<-p.done
}

// Pause stops a process without killing it, so it looks crashed to the others.
func (c *Cluster) Pause(id messaging.NodeID)  { c.procs[id].cmd.Process.Signal(syscall.SIGSTOP) }
func (c *Cluster) Resume(id messaging.NodeID) { c.procs[id].cmd.Process.Signal(syscall.SIGCONT) }

func (c *Cluster) Delay(from, to messaging.NodeID, d time.Duration) {
	c.proxies[Link{from, to}].delay.Store(int64(d))
}

func (c *Cluster) State() coordinator.State {
	st, err := coordinator.LoadState(filepath.Join(c.Cfg.Dir, string(pipeline.CoordID)))
	if err != nil {
		c.t.Fatal(err)
	}
	return st
}

// WaitComplete waits until snapshot n (or a later one) is complete.
func (c *Cluster) WaitComplete(n uint64, timeout time.Duration) {
	c.t.Helper()
	for end := time.Now().Add(timeout); c.State().LatestComplete < n; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			c.t.Fatalf("snapshot %d not complete after %v", n, timeout)
		}
	}
}

func (c *Cluster) WaitLedger(timeout time.Duration) pipeline.LedgerState {
	c.t.Helper()
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		var st pipeline.LedgerState
		b, err := os.ReadFile(filepath.Join(c.Cfg.Dir, string(pipeline.Ledger), "ledger.json"))
		if err == nil && json.Unmarshal(b, &st) == nil {
			return st
		}
	}
	c.t.Fatalf("ledger not done after %v", timeout)
	return pipeline.LedgerState{}
}

type logLine struct {
	at   time.Time
	text string // e.g. "crash F2"
}

func (c *Cluster) coordLog() []logLine { return c.readLog(pipeline.CoordID) }

func (c *Cluster) readLog(id messaging.NodeID) []logLine {
	b, _ := os.ReadFile(c.logPath(id))
	var out []logLine
	for _, line := range strings.Split(string(b), "\n") {
		if len(line) < 27 {
			continue
		}
		if at, err := time.ParseInLocation("2006/01/02 15:04:05.000000", line[:26], time.Local); err == nil {
			out = append(out, logLine{at, line[27:]})
		}
	}
	return out
}

// WaitLog waits for a coordinator log line starting with text, logged at or
// after since, and returns when it was logged.
func (c *Cluster) WaitLog(text string, since time.Time, timeout time.Duration) time.Time {
	c.t.Helper()
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for _, l := range c.coordLog() {
			if strings.HasPrefix(l.text, text) && !l.at.Before(since) {
				return l.at
			}
		}
	}
	c.t.Fatalf("coordinator did not log %q within %v", text, timeout)
	return time.Time{}
}

// Logged reports whether id's log (all its runs) contains text.
func (c *Cluster) Logged(id messaging.NodeID, text string) bool {
	b, _ := os.ReadFile(c.logPath(id))
	return strings.Contains(string(b), text)
}

// Snapshot loads every node's part of snapshot id, or nil if a part is missing.
func (c *Cluster) Snapshot(id uint64) map[messaging.NodeID]*messaging.SnapshotRecord {
	snaps := map[messaging.NodeID]*messaging.SnapshotRecord{}
	for _, n := range pipeline.Nodes {
		rec, err := messaging.LoadSnapshot(filepath.Join(c.Cfg.Dir, string(n)), id, n)
		if err != nil {
			return nil
		}
		snaps[n] = rec
	}
	return snaps
}

// CheckS1: for every channel i->j, each message i sent before its snapshot was
// received by j before j's snapshot or is in j's channel state, never both.
// with fifo channels: Received_j[i] <= Sent_i[j], and the channel state is
// exactly seqs Received_j[i]+1 .. Sent_i[j].
func CheckS1(snaps map[messaging.NodeID]*messaging.SnapshotRecord) error {
	for i, si := range snaps {
		for j, sj := range snaps {
			if i == j {
				continue
			}
			sent, recv, cs := si.Sent[j], sj.Received[i], sj.ChannelState[i]
			if recv > sent || uint64(len(cs)) != sent-recv {
				return fmt.Errorf("%s->%s: sent %d, received %d, in transit %d", i, j, sent, recv, len(cs))
			}
			for k, m := range cs {
				if want := recv + uint64(k) + 1; m.Seq != want {
					return fmt.Errorf("%s->%s: in-transit message %d has seq %d, want %d", i, j, k, m.Seq, want)
				}
			}
		}
	}
	return nil
}

type proxy struct {
	ln    net.Listener
	delay atomic.Int64
}

func newProxy(t *testing.T, target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	p := &proxy{ln: ln}
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(in, target)
		}
	}()
	return p
}

// serve delays every chunk from in to target. one goroutine writes them in
// arrival order, so delayed bytes never overtake each other.
func (p *proxy) serve(in net.Conn, target string) {
	var out net.Conn
	for start := time.Now(); ; time.Sleep(50 * time.Millisecond) { // the target may not be up yet
		var err error
		if out, err = net.Dial("tcp", target); err == nil {
			break
		}
		if time.Since(start) > 10*time.Second {
			in.Close()
			return
		}
	}
	go func() {
		io.Copy(in, out) // returns when the target closes, e.g. it crashed
		in.Close()
	}()
	type chunk struct {
		b   []byte
		due time.Time
	}
	q := make(chan chunk, 1<<14)
	go func() {
		defer close(q)
		buf := make([]byte, 32<<10)
		for {
			n, err := in.Read(buf)
			if n > 0 {
				q <- chunk{append([]byte(nil), buf[:n]...), time.Now().Add(time.Duration(p.delay.Load()))}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range q {
		time.Sleep(time.Until(c.due))
		if _, err := out.Write(c.b); err != nil {
			break
		}
	}
	out.Close()
	for range q { // let the reader finish
	}
}
