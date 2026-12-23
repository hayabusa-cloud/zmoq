// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package relay_test

import (
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/wire"
	"code.hybscloud.com/zmoq/relay"
)

func BenchmarkRelay(b *testing.B) {
	for copies, name := range []string{"single", "replicated"} {
		b.Run(name, func(b *testing.B) {
			grant := func(zmoq.Session, zmoq.Track) bool { return true }
			r, err := relay.New(relay.Options{Publishers: copies + 1, Authorize: grant, AuthorizePublish: grant})
			if err != nil {
				b.Fatal(err)
			}
			dst := attach(b, r.Handler(), true)
			sources := make([]*peer, copies+1)
			for j := range sources {
				sources[j] = attach(b, r.Handler(), true)
				announce(b, sources[j])
			}
			dst.join()
			for _, p := range sources {
				p.run()
				acceptLive(p, 1, 7, nil)
				p.e.Remote(6, true)
				p.e.Input(6, wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 1, Priority: 128}))
			}
			dst.run()
			payload := make([]byte, 1200)
			buf := wire.AppendObject(nil, wire.Header{Size: uint64(len(payload))}, false)
			buf = append(buf, payload...)
			now := time.Now()
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				for _, p := range sources {
					if p.e.Input(6, buf) != len(buf) {
						b.Fatal("short input")
					}
				}
				dst.e.Step(now)
				dst.e.Step(now)
				out := dst.b[7]
				if len(out) < len(payload) || len(out) > len(payload)+32 {
					b.Fatalf("output size %d", len(out))
				}
				dst.b[7] = out[:0]
			}
		})
	}
}

func BenchmarkRelayFiltered(b *testing.B) {
	for _, size := range []int{1200, 64 << 10} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			r, err := relay.New(relay.Options{Authorize: func(zmoq.Session, zmoq.Track) bool { return true }})
			if err != nil {
				b.Fatal(err)
			}
			src := attach(b, r.Upstream(), false)
			dst := attach(b, r.Downstream(), true)
			filter := wire.Filter{Mode: zmoq.From, Start: wire.Location{Group: 2}}
			request(b, dst, 0, wire.Subscribe, wire.Message{Track: liveTrack, Params: wire.Params{Priority: 128, Filter: filter}})
			src.run()
			acceptLive(src, 0, 7, nil)
			dst.run()
			src.e.Remote(7, true)
			src.e.Input(7, wire.AppendGroup(nil, wire.Subgroup{Alias: 7, Group: 1, Priority: 128}))
			buf := wire.AppendObject(nil, wire.Header{Size: uint64(size)}, false)
			buf = append(buf, make([]byte, size)...)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if src.e.Input(7, buf) != len(buf) {
					b.Fatal("short input")
				}
			}
			dst.run()
			if len(dst.b[7]) != 0 || dst.resets != 0 || src.stops != 0 {
				b.Fatal("unexpected delivery or cancellation")
			}
		})
	}
}
