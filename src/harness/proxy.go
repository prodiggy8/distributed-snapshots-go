// package harness runs the pipeline as processes behind proxies, injects
// faults and checks the spec.
package harness

import (
	"net"
	"sync"
	"time"
)

// Proxy forwards raw tcp bytes to target with a delay per direction. bytes
// leave in arrival order, so delays never reorder a stream.
// forward = dialer -> target, reverse = target -> dialer.
type Proxy struct {
	target string
	ln     net.Listener

	mu       sync.Mutex
	fwdDelay time.Duration
	revDelay time.Duration
	dialWait time.Duration
	blocked  bool
	paused   bool
	resumed  *sync.Cond
	links    map[*link]bool
	closed   bool

	wg sync.WaitGroup
}

type link struct {
	a, b net.Conn
	once sync.Once
}

func (l *link) close() {
	l.once.Do(func() {
		l.a.Close()
		l.b.Close()
	})
}

func NewProxy(listenAddr, target string) (*Proxy, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	p := &Proxy{target: target, ln: ln, links: map[*link]bool{}, dialWait: 10 * time.Second}
	p.resumed = sync.NewCond(&p.mu)
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

func (p *Proxy) Addr() string { return p.ln.Addr().String() }

func (p *Proxy) SetDelay(d time.Duration) {
	p.mu.Lock()
	p.fwdDelay = d
	p.mu.Unlock()
}

func (p *Proxy) SetReverseDelay(d time.Duration) {
	p.mu.Lock()
	p.revDelay = d
	p.mu.Unlock()
}

// Pause holds traffic both ways without losing it.
func (p *Proxy) Pause() {
	p.mu.Lock()
	p.paused = true
	p.mu.Unlock()
}

func (p *Proxy) Resume() {
	p.mu.Lock()
	p.paused = false
	p.resumed.Broadcast()
	p.mu.Unlock()
}

// Cut drops open connections and queued bytes; use Block to refuse new ones.
func (p *Proxy) Cut() {
	p.mu.Lock()
	links := make([]*link, 0, len(p.links))
	for l := range p.links {
		links = append(links, l)
	}
	p.mu.Unlock()
	for _, l := range links {
		l.close()
	}
}

func (p *Proxy) Block() {
	p.mu.Lock()
	p.blocked = true
	p.mu.Unlock()
}

func (p *Proxy) Unblock() {
	p.mu.Lock()
	p.blocked = false
	p.mu.Unlock()
}

func (p *Proxy) Close() error {
	p.mu.Lock()
	p.closed = true
	p.paused = false
	p.resumed.Broadcast()
	p.mu.Unlock()
	err := p.ln.Close()
	p.Cut()
	p.wg.Wait()
	return err
}

// SetDialWait: how long to retry an unreachable target (default 10s). nodes
// dial once and start in any order, so we wait for late targets.
func (p *Proxy) SetDialWait(d time.Duration) {
	p.mu.Lock()
	p.dialWait = d
	p.mu.Unlock()
}

func (p *Proxy) acceptLoop() {
	defer p.wg.Done()
	for {
		in, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.connect(in)
		}()
	}
}

func (p *Proxy) connect(in net.Conn) {
	p.mu.Lock()
	refuse := p.blocked || p.closed
	deadline := time.Now().Add(p.dialWait)
	p.mu.Unlock()
	if refuse {
		in.Close()
		return
	}
	var out net.Conn
	for {
		var err error
		if out, err = net.DialTimeout("tcp", p.target, time.Second); err == nil {
			break
		}
		p.mu.Lock()
		closed := p.closed
		p.mu.Unlock()
		if closed || time.Now().After(deadline) {
			in.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	l := &link{a: in, b: out}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		l.close()
		return
	}
	p.links[l] = true
	p.mu.Unlock()

	var done sync.WaitGroup
	done.Add(2)
	p.wg.Add(2)
	go func() { defer p.wg.Done(); defer done.Done(); p.pump(l, in, out, true) }()
	go func() { defer p.wg.Done(); defer done.Done(); p.pump(l, out, in, false) }()
	done.Wait()
	l.close()
	p.mu.Lock()
	delete(p.links, l)
	p.mu.Unlock()
}

type chunk struct {
	data []byte
	due  time.Time
}

// pump: a reader timestamps chunks, this goroutine writes them in order
// once due.
func (p *Proxy) pump(l *link, src, dst net.Conn, forward bool) {
	q := make(chan chunk, 1<<14)
	go func() {
		defer close(q)
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				p.mu.Lock()
				d := p.revDelay
				if forward {
					d = p.fwdDelay
				}
				p.mu.Unlock()
				q <- chunk{data: append([]byte(nil), buf[:n]...), due: time.Now().Add(d)}
			}
			if err != nil {
				return
			}
		}
	}()

	defer func() {
		// pass eof on after the queued bytes
		if tc, ok := dst.(*net.TCPConn); ok {
			tc.CloseWrite()
		}
		for range q { // let the reader finish
		}
	}()
	for c := range q {
		if wait := time.Until(c.due); wait > 0 {
			time.Sleep(wait)
		}
		p.mu.Lock()
		for p.paused {
			p.resumed.Wait()
		}
		p.mu.Unlock()
		if _, err := dst.Write(c.data); err != nil {
			l.close()
			return
		}
	}
}
