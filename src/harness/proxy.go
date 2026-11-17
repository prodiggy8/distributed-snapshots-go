// package harness runs the pipeline as processes behind proxies, injects
// faults and checks the spec.
package harness

import (
	"net"
	"sync"
	"time"
)

// Proxy forwards raw tcp bytes to target, delaying dialer -> target traffic.
// bytes leave in arrival order, so delays never reorder a stream.
type Proxy struct {
	target string
	ln     net.Listener

	mu     sync.Mutex
	delay  time.Duration
	links  map[*link]bool
	closed bool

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
	p := &Proxy{target: target, ln: ln, links: map[*link]bool{}}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

func (p *Proxy) Addr() string { return p.ln.Addr().String() }

func (p *Proxy) SetDelay(d time.Duration) {
	p.mu.Lock()
	p.delay = d
	p.mu.Unlock()
}

// Cut drops open connections and queued bytes, like a broken link.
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

func (p *Proxy) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	err := p.ln.Close()
	p.Cut()
	p.wg.Wait()
	return err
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

// connect retries the target for a while: nodes dial once and start in any
// order, so the target may not be up yet.
func (p *Proxy) connect(in net.Conn) {
	deadline := time.Now().Add(10 * time.Second)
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
				var d time.Duration
				if forward {
					p.mu.Lock()
					d = p.delay
					p.mu.Unlock()
				}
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
		if _, err := dst.Write(c.data); err != nil {
			l.close()
			return
		}
	}
}
