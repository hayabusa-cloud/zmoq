// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package native

import (
	"io"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq"
	q "code.hybscloud.com/zqic"
)

func (c *conn) Open(uni bool) (uint64, error) {
	var s *q.Stream
	var err error
	if uni {
		s, err = c.f.OpenUniStream()
	} else {
		s, err = c.f.OpenStream()
	}
	if err == q.ErrStreamLimit {
		if uni {
			return 0, c.f.StreamAvailable(q.StreamUni, c.uniAvailable)
		}
		return 0, c.f.StreamAvailable(q.StreamBidi, c.bidiAvailable)
	}
	if err != nil {
		return 0, err
	}
	return uint64(s.ID), nil
}
func (c *conn) uniAvailable()  { c.engine.Available(true) }
func (c *conn) bidiAvailable() { c.engine.Available(false) }
func (c *conn) Write(id uint64, p []byte, fin bool) (int, error) {
	w, err := c.f.StreamWriter(q.StreamID(id))
	if err != nil {
		return 0, err
	}
	if fin {
		return 0, w.CloseWrite()
	}
	return w.Write(p)
}
func (c *conn) Protect(id, end uint64) {
	if w, err := c.f.StreamWriter(q.StreamID(id)); err == nil {
		_ = w.RequireReliablePrefix(end)
	}
}
func (c *conn) Reset(id, code uint64) {
	if c.failed {
		return
	}
	if w, err := c.f.StreamWriter(q.StreamID(id)); err == nil {
		_ = w.ResetWrite(code)
	}
}
func (c *conn) Stop(id, code uint64) {
	delete(c.reads, q.StreamID(id))
	if !c.failed {
		_ = c.f.StopRead(q.StreamID(id), code)
	}
}
func (c *conn) Resume(id uint64) {
	if c.failed {
		return
	}
	r, err := c.f.StreamReader(q.StreamID(id))
	if err != nil {
		c.end(id, err)
		return
	}
	c.readable(r)
}
func (c *conn) Release(id uint64) { delete(c.reads, q.StreamID(id)) }
func (c *conn) Datagram(p []byte) error {
	if n, ok := c.f.MaxDatagramPayload(); ok && len(p) > n {
		return zmoq.ErrLimit
	}
	return c.f.QueueDatagram(p)
}
func (c *conn) Close(code uint64) { _ = c.f.Close(code, nil, time.Now()) }

func (c *conn) OnConnection(*q.ConnState) {}
func (c *conn) OnConnectionClose(_ *q.ConnState, _ uint64, _ []byte) {
	if c.f != nil {
		c.fail(c.f.CloseCause())
	}
}
func (c *conn) OnStream(_ *q.ConnState, id q.StreamID) {
	c.engine.Remote(uint64(id), id.Type() == q.StreamUni)
}

// Peer reset can discard buffered input while a consumer is paused.
func (c *conn) OnReceiveFinalSize(_ *q.ConnState, id q.StreamID, _ uint64) {
	if !c.failed && c.f != nil {
		if r, err := c.f.StreamReader(id); err == nil {
			c.readable(r)
		}
	}
}
func (c *conn) OnStreamData(*q.ConnState, q.StreamID, []byte, bool) {}
func (c *conn) OnStreamReset(*q.ConnState, q.StreamID, uint64)      {}
func (c *conn) OnStopSending(_ *q.ConnState, id q.StreamID, code uint64) {
	c.engine.Stopped(uint64(id), &zmoq.Error{Scope: "stop", Code: code})
}
func (c *conn) OnDatagram(_ *q.ConnState, b []byte) { c.engine.Datagram(b) }
func (c *conn) writable(w q.StreamWriter)           { c.engine.Writable(uint64(w.ID())) }
func (c *conn) readable(r q.StreamReader)           { c.reads[r.ID()] = r; c.Wake() }

func (c *conn) end(id uint64, err error) {
	if err == io.EOF {
		err = nil
	} else if reset, ok := err.(q.StreamResetError); ok {
		err = &zmoq.Error{Scope: "stream", Code: reset.Code}
	}
	c.engine.End(id, err)
}

func (c *conn) read() {
	for id, r := range c.reads {
		delete(c.reads, id)
		p, _, err := r.Peek()
		if err == iox.ErrWouldBlock {
			err = r.Readable(1)
			if err == iox.ErrWouldBlock {
				continue
			}
		}
		if err != nil {
			c.end(uint64(id), err)
			continue
		}
		if len(p) == 0 {
			continue
		}
		n := c.engine.Input(uint64(id), p)
		if n > 0 {
			if err := r.Consume(n); err != nil {
				c.end(uint64(id), err)
				continue
			}
		}
		if n == len(p) {
			c.reads[id] = r
		}
	}
}
