// package wire sends messaging.Message over tcp as a gob stream, same
// framing as messaging.Node.
package wire

import (
	"encoding/gob"
	"net"
	"sync"
	"time"

	"p3/messaging"
)

// Conn is safe for concurrent Send; Recv from one goroutine only.
type Conn struct {
	c   net.Conn
	dec *gob.Decoder

	wmu sync.Mutex
	enc *gob.Encoder
}

func New(c net.Conn) *Conn {
	return &Conn{c: c, enc: gob.NewEncoder(c), dec: gob.NewDecoder(c)}
}

func Dial(addr string, timeout time.Duration) (*Conn, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	return New(c), nil
}

// Send fails after timeout so a stopped peer can't block us (<= 0: no limit).
func (c *Conn) Send(m *messaging.Message, timeout time.Duration) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if timeout > 0 {
		c.c.SetWriteDeadline(time.Now().Add(timeout))
		defer c.c.SetWriteDeadline(time.Time{})
	}
	return c.enc.Encode(m)
}

func (c *Conn) Recv() (*messaging.Message, error) {
	var m messaging.Message
	if err := c.dec.Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func (c *Conn) Close() error { return c.c.Close() }
