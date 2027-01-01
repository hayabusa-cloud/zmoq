// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/tempo"
)

// Cursor is the copyable progress history. The output owns the actual spans.
type Cursor struct{ Offset, Header int }

func (c Cursor) Observe() int { return max(0, c.Offset-c.Header) }
func (c Cursor) Step(n int) Cursor {
	if n > 0 && n <= int(^uint(0)>>1)-c.Offset {
		c.Offset += n
	}
	return c
}

type output struct {
	cursor                                 Cursor
	head, data                             []byte
	active, fin, pending, waiting, aborted bool
	cause                                  error
}

// A FIN can follow payload settlement. The cursor still records the
// accepted count even after both spans have been released.
func (t *output) span() []byte {
	if k := t.cursor.Offset; k < len(t.head) {
		return t.head[k:]
	}
	if len(t.data) != 0 {
		return t.data[t.cursor.Observe():]
	}
	return nil
}

func (s *stream) queue(head []byte, fin bool) {
	s.tx = output{head: head, cursor: Cursor{Header: len(head)}, active: true, fin: fin}
}
func (s *stream) uni() bool { return s.req == nil || s.send != nil }
func (s *stream) runnable() bool {
	t := &s.tx
	return t.active && !t.pending && !t.waiting
}

func (s *stream) write() error {
	t := &s.tx
	if !s.runnable() {
		return nil
	}
	if t.cause != nil {
		return t.cause
	}
	if !s.opened {
		id, err := s.e.link.Open(s.uni())
		if err == iox.ErrWouldBlock {
			t.waiting = true
			return nil
		}
		if err != nil {
			return err
		}
		s.attach(id)
		if s.send != nil {
			s.req.count++
		}
	}
	p := t.span()
	fin := len(p) == 0 && t.fin
	if len(p) == 0 && !fin {
		t.active = false
		return nil
	}
	n, err := s.e.link.Write(s.id, p, fin)
	// Stream headers identify the request. Forwarding starts only when
	// the binding takes a byte of this record, including an async loan.
	if a := s.send; a != nil && !a.startDue.IsZero() && (n > a.prefix || err == ErrPending && len(p) > a.prefix) {
		a.startDue = time.Time{}
	}
	if err == ErrPending {
		t.pending = true
		return nil
	}
	s.apply(n, err)
	return t.cause
}

func (s *stream) apply(n int, err error) {
	t := &s.tx
	remaining := len(t.span())
	if n < 0 || n > remaining || err == nil && n == 0 && remaining > 0 {
		t.cause = ErrState
		return
	}
	if a := s.send; a != nil && a.prefix > 0 {
		end := t.cursor.Offset + a.prefix
		var left protection
		t.cursor, left = tempo.Both(t.cursor, protection(a.prefix)).Step(n).Parts()
		a.prefix = left.Observe()
		if a.prefix == 0 {
			s.e.link.Protect(s.id, uint64(end))
		}
	} else {
		t.cursor = t.cursor.Step(n)
	}
	if err != nil && err != iox.ErrWouldBlock {
		t.cause = err
		return
	}
	if len(t.span()) == 0 {
		// The object deadline ends at handoff. A pending FIN has its own clock.
		if s.send != nil {
			s.send.objectDue = time.Time{}
		} else if s.req != nil && s.req.replyDepth != 0 && remaining != 0 {
			s.req.replyDepth--
		}
		if !t.fin || remaining == 0 && err == nil {
			t.active = false
			if s.send == nil {
				// Control frames have no payload callback. Drop the bytes
				// here for both synchronous and asynchronous handoff.
				t.head = nil
			}
			return
		}
	}
	t.waiting = err == iox.ErrWouldBlock
}

func (s *stream) abortIO(code uint64) {
	t := &s.tx
	if !s.opened || t.aborted {
		return
	}
	t.aborted = true
	s.e.link.Reset(s.id, code)
	if !s.uni() {
		s.e.link.Stop(s.id, code)
	}
}

// Written discharges one asynchronous borrow, even during shutdown.
func (e *Engine) Written(id uint64, n int, err error) {
	s := e.streams[id]
	if s == nil || !s.tx.pending {
		return
	}
	s.tx.pending = false
	s.apply(n, err)
	// Shutdown fixes the cause before the next owner turn. A late result
	// still contributes its accepted bytes and schedules settlement.
	failed := s.tx.cause != nil && !e.closing
	if a := s.send; a != nil {
		// Commit the result before a later revocation can change its cause.
		if failed {
			a.setCause(s.tx.cause)
		}
		a.reschedule()
		return
	}
	if r := s.req; r != nil {
		// A later FIN must observe the failed write even before Step.
		if failed && r.cause == nil {
			r.cancel(s.tx.cause)
			return
		}
		e.requestsDue.add(s.slot)
	} else if failed {
		// SETUP and GOAWAY failures close admission before the next event.
		e.shutdown(s.tx.cause, true)
		return
	}
	e.wake()
}

func (e *Engine) Writable(id uint64) {
	if s := e.streams[id]; s != nil && s.tx.waiting {
		s.tx.waiting = false
		if s.send != nil {
			e.sendsDue.add(s.slot)
		} else if s.req != nil {
			e.requestsDue.add(s.slot)
		}
		e.wake()
	}
}

func (s *stream) openReady() bool {
	if s.opened || !s.tx.waiting {
		return false
	}
	s.tx.waiting = false
	return true
}

func (e *Engine) Available(uni bool) {
	wake := false
	if uni {
		wake = e.control.openReady()
		for i := range e.senders {
			if a := &e.senders[i]; a.used && a.openReady() {
				e.sendsDue.add(i)
				wake = true
			}
		}
	} else {
		for i := range e.requests {
			if e.requests[i].openReady() {
				e.requestsDue.add(i)
				wake = true
			}
		}
	}
	if wake {
		e.wake()
	}
}

func (e *Engine) Stopped(id uint64, err error) {
	s := e.streams[id]
	if s == nil || e.closing {
		return
	}
	switch {
	case s == &e.control:
		e.fail(0x306)
	case s.send != nil:
		// An unqualified peer stop must remain distinguishable from a
		// local reset when a relay has a replacement waiting.
		if err == nil {
			err = &Error{Scope: "stop"}
		}
		s.send.abort(err)
	case s.req != nil:
		if err == nil {
			err = ErrCanceled
		}
		s.req.cancel(err)
	}
}

// protection counts the bytes left in the reliable subgroup prefix.
type protection int

func (p protection) Observe() int          { return int(p) }
func (p protection) Step(n int) protection { return p - protection(min(max(n, 0), int(p))) }
