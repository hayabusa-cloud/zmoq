// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core

import (
	"cmp"
	"math/bits"
	"slices"
	"time"

	"code.hybscloud.com/zmoq/internal/wire"
)

// One bit per slot bounds deferred work even when a wake is repeated.
// Only live operations, drain deadlines and paused resumes need a visit.
type workset []uint64

// The idle check reads one contiguous set. Each scheduling phase owns
// a disjoint range of whole words within it.
func (e *Engine) initWorksets() {
	requests := (len(e.requests) + 63) / 64
	reads := (len(e.receivers) + 63) / 64
	sends := (len(e.senders) + 63) / 64
	e.work = make(workset, requests+reads+2*sends)
	w := e.work
	e.sendsDue, w = w[:sends:sends], w[sends:]
	e.parkedTimers, w = w[:sends:sends], w[sends:]
	e.requestsDue, e.readsDue = w[:requests:requests], w[requests:]
}

func (w workset) add(i int)      { w[i/64] |= 1 << uint(i%64) }
func (w workset) remove(i int)   { w[i/64] &^= 1 << uint(i%64) }
func (w workset) has(i int) bool { return w[i/64]&(1<<uint(i%64)) != 0 }
func (w workset) empty() bool {
	for _, word := range w {
		if word != 0 {
			return false
		}
	}
	return true
}
func (w workset) each(yield func(int) bool) {
	for base, m := range w {
		for m != 0 {
			if !yield(64*base + bits.TrailingZeros64(m)) {
				return
			}
			m &= m - 1
		}
	}
}

func (a *sender) subscriberPriority() byte {
	if a.fetch && a.req.kind != wire.Fetch {
		return a.fetchPriority
	}
	return a.req.params.Priority
}

func (a *sender) oppositeFill() bool {
	return a.fetch && a.req.kind != wire.Fetch && a.cursor.Descending != a.req.params.Descending
}

func priority(a, b *sender) int {
	if n := cmp.Compare(a.subscriberPriority(), b.subscriberPriority()); n != 0 {
		return n
	}
	if n := cmp.Compare(a.group.Priority, b.group.Priority); n != 0 {
		return n
	}
	return cmp.Compare(a.req.slot, b.req.slot)
}

// Draft 23 section 5.1.2 orders runnable objects at the transport handoff.
func order(a, b *sender) int {
	if n := priority(a, b); n != 0 {
		return n
	}
	if n := cmp.Compare(a.group.ID, b.group.ID); n != 0 {
		if a.req.params.Descending {
			return -n
		}
		return n
	}
	if a.fetch != b.fetch {
		if a.fetch {
			return -1
		}
		return 1
	}
	return cmp.Compare(a.group.Subgroup, b.group.Subgroup)
}

// A pairwise exception for opposite-order fills would make order cyclic.
// Keep same-group fills with their live peers. Within each priority and
// request, move the remaining opposite-order fills behind the live groups.
func deferFills(ready, scratch []*sender) {
	// A single fill and live stream need at most one swap.
	if len(ready) == 2 {
		a, b := ready[0], ready[1]
		if a.oppositeFill() && !b.fetch && a.group.ID != b.group.ID && priority(a, b) == 0 {
			ready[0], ready[1] = b, a
		}
		return
	}
	for len(ready) > 1 {
		last := ready[len(ready)-1]
		// A fill with no live sender after it is already in place.
		if last.fetch {
			ready = ready[:len(ready)-1]
			continue
		}
		// Fills precede live objects within each group. Walking backward
		// makes the nearest live group known before a fill is considered.
		live := last.group.ID
		pending := scratch[:0]
		i, end := len(ready)-1, len(ready)-1
		for i > 0 && priority(last, ready[i-1]) == 0 {
			i--
			a := ready[i]
			if !a.fetch {
				live = a.group.ID
			} else if a.group.ID != live && a.oppositeFill() {
				pending = append(pending, a)
				continue
			}
			end--
			ready[end] = a
		}
		if len(pending) != 0 {
			copy(ready[i:], ready[end:])
			slices.Reverse(pending)
			copy(ready[len(ready)-len(pending):], pending)
		}
		ready = ready[:i]
	}
}

// Step processes one bounded turn. Ready excludes waits with a registered wake.
// A nonzero deadline is absolute. Retirement follows every outstanding result.
func (e *Engine) Step(now time.Time) (ready bool, deadline time.Time, retired bool) {
	if e.closed {
		return false, time.Time{}, true
	}
	// Most sessions on a shared owner are idle. Check work bits before
	// scanning deadlines or building the send order.
	if e.ready && !e.closing && !e.control.tx.active && !e.capacity && e.goAwayDue.IsZero() && len(e.receipts) == 0 && e.work.empty() {
		return false, time.Time{}, false
	}

	if !e.closing && len(e.receipts) != 0 && !now.Before(e.receipts[0].until) {
		live := e.receipts[:0]
		for _, r := range e.receipts {
			if !now.Before(r.until) {
				// A native writer rejects reset if FIN has already committed.
				e.link.Reset(r.id, 2)
				e.releaseTimer()
			} else {
				live = appendReceipt(live, r)
			}
		}
		e.receipts = live
	}
	if !e.goAwayDue.IsZero() {
		if now.Before(e.goAwayDue) {
			deadline = earlier(deadline, e.goAwayDue)
		} else {
			e.goAwayDue = time.Time{}
			for i := range e.requests {
				if e.requests[i].used {
					e.fail(0x10)
					break
				}
			}
		}
	}
	if !e.closing && (e.control.tx.active || !e.sent) {
		if err := e.control.write(); err != nil {
			e.shutdown(err, true)
		} else if !e.control.tx.active {
			e.sent = true
			e.checkReady()
		}
		ready = e.control.runnable()
	}
	for i := range e.requestsDue.each {
		e.requestsDue.remove(i)
		r := &e.requests[i]
		if !r.used {
			continue
		}
		r.step(now)
		if r.used {
			due := earlier(r.deadline, r.until)
			// Credit, write completion and dependent stream retirement
			// each schedule the request when they make progress possible.
			run := r.cause == nil && r.runnable()
			if run || !due.IsZero() {
				e.requestsDue.add(i)
			}
			ready = ready || run
			deadline = earlier(deadline, due)
		}
	}
	for i := range e.readsDue.each {
		e.readsDue.remove(i)
		d := &e.receivers[i]
		if !d.opened {
			continue
		}
		// Another callback can cancel this request after its turn.
		if d.req != nil && d.req.cause != nil {
			d.stop(d.req.cause)
			continue
		}
		if e.closing {
			d.release(e.err())
			continue
		}
		if d.early {
			if r := d.request(); r != nil {
				d.bind(r)
				if !d.opened {
					continue
				}
				if d.fin {
					d.release(d.earlyErr)
					continue
				}
			} else if !now.Before(d.deadline) {
				d.stop(ErrTimeout)
				continue
			}
			if d.early {
				e.readsDue.add(i)
			}
			deadline = earlier(deadline, d.deadline)
		}
		if d.resume {
			d.resume = false
			e.link.Resume(d.id)
		}
	}
	// A timer keeps a wait visible without putting it in the priority
	// order. A simultaneous transport event owns the same single step.
	for i := range e.parkedTimers.each {
		if !e.sendsDue.has(i) {
			due := e.senders[i].deadline()
			if now.Before(due) {
				deadline = earlier(deadline, due)
				continue
			}
			e.sendsDue.add(i)
		}
		e.parkedTimers.remove(i)
	}
	e.sendOrder = e.sendOrder[:0]
	mixed := false
	for i := range e.sendsDue.each {
		if a := &e.senders[i]; a.used {
			e.sendOrder = append(e.sendOrder, a)
			mixed = mixed || a.oppositeFill()
		} else {
			e.sendsDue.remove(i)
		}
	}
	if len(e.sendOrder) > 1 {
		slices.SortFunc(e.sendOrder, order)
		if mixed {
			deferFills(e.sendOrder, e.sendOrder[len(e.senders):len(e.senders)])
		}
	}
	for _, a := range e.sendOrder {
		// Recheck from an earlier callback can use this turn. A later
		// callback must be able to schedule the next one.
		e.sendsDue.remove(a.slot)
		a.step(now)
		if a.used {
			run := a.runnable() || a.cause != nil && !a.tx.pending
			if run {
				e.sendsDue.add(a.slot)
				ready = true
			}
			if a.cause == nil && a.timed() {
				if !run {
					e.parkedTimers.add(a.slot)
				}
				deadline = earlier(deadline, a.deadline())
			}
		}
	}
	if e.closing {
		if e.local {
			e.local = false
			var code uint64
			if cause, ok := e.cause.(*Error); ok {
				code = cause.Code
			} else if e.cause != nil {
				code = 1
			}
			e.link.Close(code)
		}
		if e.control.tx.pending {
			return false, time.Time{}, false
		}
		for i := range e.senders {
			if a := &e.senders[i]; a.used {
				return !a.tx.pending, time.Time{}, false
			}
		}
		for i := range e.requests {
			if r := &e.requests[i]; r.used {
				return !r.tx.pending, time.Time{}, false
			}
		}
		e.closed = true
		if !e.ready && e.h.OnOpenError != nil {
			e.h.OnOpenError(e.err())
		} else if e.h.OnClose != nil {
			e.h.OnClose(e.session(), e.cause)
		}
		return false, time.Time{}, true
	}
	if e.capacity {
		e.capacity = false
		if e.h.OnCapacity != nil {
			e.h.OnCapacity(e.session())
		}
	}
	// Retirement callbacks can reuse a sender slot or revoke its receipt.
	if len(e.receipts) != 0 {
		deadline = earlier(deadline, e.receipts[0].until)
	}
	return ready, deadline, false
}
