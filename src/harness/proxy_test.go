package harness

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func echoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	return ln.Addr().String()
}

func newTestProxy(t *testing.T, target string) *Proxy {
	t.Helper()
	p, err := NewProxy("127.0.0.1:0", target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func roundTrip(t *testing.T, c net.Conn, msg string) time.Duration {
	t.Helper()
	start := time.Now()
	if _, err := c.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(msg))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != msg {
		t.Fatalf("got %q, want %q", buf, msg)
	}
	return time.Since(start)
}

func TestProxyForwards(t *testing.T) {
	p := newTestProxy(t, echoServer(t))
	c := dial(t, p.Addr())
	roundTrip(t, c, "hello")
}

func TestProxyDelayBothDirections(t *testing.T) {
	p := newTestProxy(t, echoServer(t))
	p.SetDelay(100 * time.Millisecond)
	p.SetReverseDelay(50 * time.Millisecond)
	c := dial(t, p.Addr())
	if took := roundTrip(t, c, "x"); took < 150*time.Millisecond {
		t.Fatalf("round trip took %v, want >= 150ms", took)
	}
	p.SetDelay(0)
	p.SetReverseDelay(0)
	if took := roundTrip(t, c, "y"); took > 100*time.Millisecond {
		t.Fatalf("round trip after clearing delay took %v", took)
	}
}

// lowering the delay mid-stream must not reorder (chandy-lamport needs fifo)
func TestProxyDelayNeverReorders(t *testing.T) {
	p := newTestProxy(t, echoServer(t))
	c := dial(t, p.Addr())
	const n = 400
	go func() {
		var b [4]byte
		for i := 0; i < n; i++ {
			switch i {
			case 100:
				p.SetDelay(200 * time.Millisecond)
			case 101:
				p.SetDelay(0) // 101 would overtake 100 if reordered
			case 300:
				p.SetDelay(20 * time.Millisecond)
			}
			binary.BigEndian.PutUint32(b[:], uint32(i))
			c.Write(b[:])
			time.Sleep(200 * time.Microsecond)
		}
	}()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var b [4]byte
	for i := 0; i < n; i++ {
		if _, err := io.ReadFull(c, b[:]); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if got := binary.BigEndian.Uint32(b[:]); got != uint32(i) {
			t.Fatalf("message %d arrived in position %d", got, i)
		}
	}
}

func TestProxyPauseHoldsTraffic(t *testing.T) {
	p := newTestProxy(t, echoServer(t))
	c := dial(t, p.Addr())
	roundTrip(t, c, "warm")
	p.Pause()
	c.Write([]byte("held"))
	c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := c.Read(make([]byte, 4)); err == nil {
		t.Fatalf("read %d bytes while paused", n)
	}
	p.Resume()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "held" {
		t.Fatalf("after resume got %q, %v", buf, err)
	}
}

func TestProxyCutAndBlock(t *testing.T) {
	p := newTestProxy(t, echoServer(t))
	c := dial(t, p.Addr())
	roundTrip(t, c, "a")

	p.Block()
	p.Cut()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection survived Cut")
	}
	// blocked: new connections closed right away
	c2 := dial(t, p.Addr())
	c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c2.Read(make([]byte, 1)); err == nil {
		t.Fatal("blocked proxy accepted a working connection")
	}

	p.Unblock()
	roundTrip(t, dial(t, p.Addr()), "b")
}

// bytes sent before the target is up arrive once it is
func TestProxyWaitsForLateTarget(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	p := newTestProxy(t, addr)
	c := dial(t, p.Addr())
	c.Write([]byte("early"))
	time.Sleep(300 * time.Millisecond)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("could not rebind %s: %v", addr, err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		s, err := ln.Accept()
		if err == nil {
			io.Copy(s, s)
			s.Close()
		}
	}()
	buf := make([]byte, 5)
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "early" {
		t.Fatalf("got %q, %v", buf, err)
	}
}

func TestProxyTargetDown(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	p := newTestProxy(t, addr)
	p.SetDialWait(200 * time.Millisecond)
	c := dial(t, p.Addr())
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection to a dead target stayed open")
	}
}
