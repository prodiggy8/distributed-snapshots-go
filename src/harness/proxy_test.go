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
