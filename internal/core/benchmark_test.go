// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
)

func BenchmarkSend(b *testing.B) {
	for _, name := range []string{"direct", "short"} {
		b.Run(name, func(b *testing.B) {
			e, l, _, g := publisher(b, zmoq.Handler{}, wire.Params{})
			data := make([]byte, 48)
			l.data = make([]byte, 0, 64)
			done := func(n int, err error) {
				if n != len(data) || err != nil {
					b.Fatal(n, err)
				}
			}
			now := time.Now()
			var id uint64
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				l.data = l.data[:0]
				if name == "short" {
					l.cap = 24
				}
				if err := g.Send(id, data, done); err != nil {
					b.Fatal(err)
				}
				id++
				e.Step(now)
				e.Step(now)
				if name == "short" {
					l.cap = 64
					e.Writable(7)
					e.Step(now)
				}
			}
		})
	}
}

func BenchmarkSendWithWaits(b *testing.B) {
	const blocked = 63
	checks := 0
	h := zmoq.Handler{
		Allow: func(a zmoq.Attempt) bool {
			if a.Group.ID != group.ID {
				checks++
			}
			return true
		},
	}
	e, l, p := subscribe(b, h, wire.Params{}, zmoq.Info{}, zmoq.Limits{Subgroups: blocked + 1})
	now := time.Now()
	l.cap = 0
	for i := range blocked {
		g, err := p.OpenSubgroup(zmoq.Group{ID: uint64(i + 2)})
		if err != nil {
			b.Fatal(err)
		}
		if err := g.Send(0, payload, func(int, error) { b.Fatal("blocked stream advanced") }); err != nil {
			b.Fatal(err)
		}
	}
	if ready, _, _ := e.Step(now); ready || checks != blocked {
		b.Fatal(ready, checks)
	}
	active, err := p.OpenSubgroup(group)
	if err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 48)
	l.cap, l.data = 64, make([]byte, 0, 64)
	completed := uint64(0)
	done := func(n int, err error) {
		if n != len(data) || err != nil {
			b.Fatal(n, err)
		}
		completed++
	}
	checks = 0
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		l.data = l.data[:0]
		if err := active.Send(completed, data, done); err != nil {
			b.Fatal(err)
		}
		e.Step(now)
		e.Step(now)
	}
	if completed != uint64(b.N) {
		b.Fatal(completed, b.N)
	}
	b.ReportMetric(float64(checks)/float64(b.N), "blocked-checks/op")
}

func BenchmarkSubgroup(b *testing.B) {
	const slots = 64
	for _, siblings := range []int{0, 4, slots - 1} {
		b.Run(strconv.Itoa(siblings), func(b *testing.B) {
			e, l, p := subscribe(b, zmoq.Handler{}, wire.Params{}, zmoq.Info{}, zmoq.Limits{Subgroups: slots})
			for id := range siblings {
				if _, err := p.OpenSubgroup(zmoq.Group{ID: uint64(id)}); err != nil {
					b.Fatal(err)
				}
			}
			data := make([]byte, 48)
			l.data = make([]byte, 0, 64)
			completed := 0
			done := func(n int, err error) {
				if n != len(data) || err != nil {
					b.Fatal(n, err)
				}
				completed++
			}
			next := group
			next.ID = slots
			now := time.Now()
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			for b.Loop() {
				l.data = l.data[:0]
				g, err := p.OpenSubgroup(next)
				if err != nil {
					b.Fatal(err)
				}
				next.ID++
				if err := g.Send(0, data, done); err != nil {
					b.Fatal(err)
				}
				if err := g.Finish(); err != nil {
					b.Fatal(err)
				}
				e.Step(now) // Header
				e.Step(now) // Payload
				e.Step(now) // FIN
			}
			if completed != b.N {
				b.Fatal(completed, b.N)
			}
		})
	}
}

func BenchmarkIdle(b *testing.B) {
	e, _, _ := engine(b, false, zmoq.Handler{})
	now := time.Now()
	b.ReportAllocs()
	for b.Loop() {
		if ready, d, done := e.Step(now); ready || done || !d.IsZero() {
			b.Fatal(ready, d, done)
		}
	}
}

func BenchmarkIdleWithBlockedRequests(b *testing.B) {
	const requests = 64
	e, l, s := engineWithLimits(b, false, zmoq.Handler{}, zmoq.Limits{Requests: requests})
	l.bidi, l.cap = 8, 0
	for range requests {
		if _, err := s.Subscribe(track); err != nil {
			b.Fatal(err)
		}
	}
	now := time.Now()
	if ready, due, _ := e.Step(now); ready || !due.IsZero() || l.bidi != 8+4*requests {
		b.Fatal(ready, due, l.bidi)
	}
	b.ReportAllocs()
	for b.Loop() {
		if ready, due, done := e.Step(now); ready || !due.IsZero() || done {
			b.Fatal(ready, due, done)
		}
	}
}
