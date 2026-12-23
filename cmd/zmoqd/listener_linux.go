// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package main

import (
	"context"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zmoq/native"
)

type preparation struct {
	opening *native.Opening
	err     error
}

type listener struct {
	b        *native.Binding
	driver   *urex.Driver
	cancel   context.CancelFunc
	prepared chan preparation
	next     *native.Opening
	waiting  int
	delay    time.Duration
	err      error
}

// Prepare one bounded reserve. No protocol work runs on this goroutine.
func (l *listener) prepare(ctx context.Context, cfg native.Config) {
	defer close(l.prepared)
	for ctx.Err() == nil {
		op, err := l.b.Prepare(cfg)
		select {
		case l.prepared <- preparation{op, err}:
			if err != nil {
				return
			}
		case <-ctx.Done():
			if op != nil {
				_ = op.Close()
			}
			return
		}
	}
}
func (l *listener) drain() {
	if l.next != nil {
		_ = l.next.Close()
	}
	for p := range l.prepared {
		if p.opening != nil {
			_ = p.opening.Close()
		}
	}
}

func (l *listener) rearm() { l.waiting++; _ = l.driver.Wake() }

func (l *listener) step(now time.Time, stopping bool) urex.DriverState {
	if stopping {
		return urex.DriverState{Retired: true}
	}
	if l.waiting == 0 || l.err != nil {
		return urex.DriverState{}
	}
	if l.next == nil {
		select {
		case p, ok := <-l.prepared:
			if !ok {
				return urex.DriverState{}
			}
			if p.err != nil {
				l.err = p.err
				l.cancel()
				return urex.DriverState{}
			}
			l.next = p.opening
		default:
			return l.retry(now)
		}
	}
	if err := l.b.Accept(l.next); err != nil {
		if err == iox.ErrWouldBlock {
			return l.retry(now)
		}
		l.err = err
		l.cancel()
		return urex.DriverState{}
	}
	l.next = nil
	l.waiting--
	l.delay = 0
	return urex.DriverState{Ready: l.waiting > 0}
}

// The prior connection can still occupy its QUIC draining slot.
// Only arm a retry for outstanding listener capacity.
func (l *listener) retry(now time.Time) urex.DriverState {
	l.delay = min(max(time.Millisecond, 2*l.delay), time.Second)
	return urex.DriverState{Deadline: now.Add(l.delay)}
}
