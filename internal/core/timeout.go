// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zmoq/internal/wire"
)

func (r *request) publisherLimits(v wire.TimeoutOverrides) (object, subgroup uint64) {
	if !v.HasObject {
		v.Object = r.timeouts.Object
	}
	if !v.HasSubgroup {
		v.Subgroup = r.timeouts.Subgroup
	}
	return v.Object, v.Subgroup
}

func effectiveTimeout(requested, limit uint64) uint64 {
	if requested == 0 || limit > 0 && limit < requested {
		return limit
	}
	return requested
}

// The first FIN freezes the selected duration, even if it is zero.
// This residual contains no clock, reservation or transport handle.
type finTimer struct {
	ms    uint64
	fixed bool
}

type finEvent struct {
	timeout uint64
	fin     bool
}

func (t finTimer) Observe() uint64 { return t.ms }

func (t finTimer) Step(e finEvent) finTimer {
	if t.fixed {
		return t
	}
	if e.fin {
		t.fixed = true
	} else {
		t.ms = e.timeout
	}
	return t
}

// RelayFIN preserves the subscriber setting across a wait for a sender or
// byte credit. The first object still supplies the publisher's limit.
type RelayFIN struct {
	At        time.Time
	requested uint64
}

// Observe freezes the first FIN, including an explicitly disabled timeout.
func (f *RelayFIN) Observe(p Publication, g Subgroup, at time.Time) {
	if !f.At.IsZero() || !p.valid() {
		return
	}
	f.At, f.requested = at, p.r.params.SubgroupTimeout
	if !g.valid() {
		return
	}
	if g.s.started {
		_ = g.ObserveFIN(at)
	} else {
		// A reserved sender already holds any requested timer credit.
		g.s.timer = g.s.timer.Step(finEvent{fin: true})
	}
}

func (a *sender) updatedTimer(requested uint64) finTimer {
	return a.timer.Step(finEvent{timeout: effectiveTimeout(requested, a.subgroupLimit)})
}

func (e *Engine) releaseTimer() {
	e.timed--
	if e.waitSend && e.timed == cap(e.receipts)-1 {
		e.waitSend = false
		e.available()
	}
}

// Admission has already checked capacity, including all senders affected
// by a single subscription update.
func (a *sender) setTimer(next finTimer) {
	old, ms := a.timer.Observe(), next.Observe()
	if old == 0 && ms != 0 {
		a.e.timed++
	} else if old != 0 && ms == 0 {
		a.e.releaseTimer()
	}
	a.timer = next
}

// Resolve publisher settings once at the first admission or an empty FIN.
func (a *sender) initTimeouts(v wire.TimeoutOverrides) error {
	r := a.req
	object, subgroup := r.publisherLimits(v)
	// Until the first admission the timer holds only the subscriber value.
	next := a.timer
	next.ms = effectiveTimeout(next.ms, subgroup)
	if next.Observe() != 0 && a.timer.Observe() == 0 {
		if !a.e.open.TimedFinish {
			return ErrState
		}
		if a.e.timed == cap(a.e.receipts) {
			a.e.waitSend = true
			return iox.ErrWouldBlock
		}
	}
	a.setTimer(next)
	a.objectLimit, a.subgroupLimit = object, subgroup
	a.objectTimeout = effectiveTimeout(r.params.ObjectTimeout, a.objectLimit)
	return nil
}

func (a *sender) observeFIN(received time.Time) {
	a.timer = a.timer.Step(finEvent{fin: true})
	a.finishDue = earlier(a.finishDue, after(received, a.timer.Observe()))
}

// Only enabling a previously disabled subscriber timeout can need credit.
func (r *request) canTimeSubgroups(ms uint64) bool {
	if ms == 0 || r.params.SubgroupTimeout != 0 {
		return true
	}
	free := cap(r.e.receipts) - r.e.timed
	if r.active <= free {
		return true
	}
	for i := range r.e.senders {
		a := &r.e.senders[i]
		if !a.used || a.req != r || a.fetch || a.cause != nil {
			continue
		}
		if a.timer.Observe() == 0 && a.updatedTimer(ms).Observe() != 0 {
			free--
			if free < 0 {
				return false
			}
		}
	}
	return true
}
