// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64)

// Package bindingtest supplies shared live binding checks.
package bindingtest

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"os"
	"testing"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/localcert"
)

const Host = "loopback.test"

func Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func Runtime(t *testing.T, m urex.Middleware, bind func(int32) error) *urex.Runtime {
	t.Helper()
	opt := urex.DefaultRuntimeOptions()
	opt.Options = []func(*uring.Options){func(o *uring.Options) { o.Entries = uring.EntriesPico; o.LockedBufferMem = 1 << 18 }}
	rt, err := urex.NewRuntime(m(urex.NoopHandler{}), opt)
	if err != nil && os.Getenv("ZMOQ_REQUIRE_URING") == "" && (errors.Is(err, os.ErrPermission) || err == iofd.ErrPermission) {
		t.Skipf("io_uring unavailable: %v", err)
	}
	Check(t, err)
	t.Cleanup(func() {
		// A fatal cleanup error can hide a panic from the driver.
		if err := rt.Shutdown(); err != nil {
			t.Errorf("runtime shutdown: %v", err)
		}
	})
	BindLoopback(t, bind)
	return rt
}

// BindLoopback transfers one ephemeral UDP socket to the supplied binding.
func BindLoopback(t *testing.T, bind func(int32) error) {
	t.Helper()
	s, err := sock.NewNetUDPSocket(false)
	Check(t, err)
	if err = s.Bind(sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 0)); err == nil {
		err = bind(s.FD().Raw())
	}
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
}

type Start func(*tls.Config, zmoq.Config, zmoq.Config) *urex.Runtime

// Datagram checks best-effort handoff and the STOP_SENDING cancellation path.
func Datagram(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var pub zmoq.Publication
	var delivered, canceled, stopped bool
	check := func(err error) {
		if err != nil {
			t.Errorf("datagram: %v", err)
			cancel()
		}
	}
	server := zmoq.Config{Handler: zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			pub, err = o.Accept()
			check(err)
		},
		OnUnsubscribe: func(_ zmoq.Publication, err error) {
			stopped = err != nil
			if canceled {
				cancel()
			}
		},
	}}
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			_, err := s.Subscribe(zmoq.Track{Namespace: []string{"status"}, Name: "state"})
			check(err)
		},
		OnSubscribed: func(_ zmoq.Subscription, err error) {
			check(err)
			if err == nil {
				// Both peers share the owner. Wait for the alias before this one-shot datagram.
				check(pub.Datagram(zmoq.Group{ID: 12, Priority: 128}, 3, []byte("up")))
			}
		},
		OnDatagram: func(sub zmoq.Subscription, m zmoq.Object, b []byte) {
			delivered = m.Group.ID == 12 && m.ID == 3 && string(b) == "up"
			check(sub.Cancel())
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			canceled = err == zmoq.ErrCanceled
			if stopped {
				cancel()
			}
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	rt := start(tc, server, client)
	err = rt.Run(ctx)
	if err != nil && err != context.Canceled || !delivered || !stopped || !canceled {
		t.Fatalf("run %v delivered %v canceled %v stopped %v", err, delivered, canceled, stopped)
	}
}

// Exchange subscribes in both directions and crosses both transport windows.
func Exchange(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ready, sent, complete, finished int
	var stopped bool
	check := func(err error) {
		if err != nil && !stopped {
			t.Errorf("exchange: %T %+v", err, err)
			stopped = true
			cancel()
		}
	}
	endpoint := func(name, other string) zmoq.Config {
		payload := bytes.Repeat([]byte(name), 3072)
		want := bytes.Repeat([]byte(other), 3072)
		offset := 0
		return zmoq.Config{Handler: zmoq.Handler{
			OnReady: func(s zmoq.Session) {
				ready++
				_, err := s.Subscribe(zmoq.Track{Namespace: []string{"s"}, Name: other})
				check(err)
			},
			OnSubscribe: func(o zmoq.Offer, tr zmoq.Track) {
				if tr.Name != name {
					t.Errorf("track %q", tr.Name)
				}
				pub, err := o.Accept()
				check(err)
				g, err := pub.OpenSubgroup(zmoq.Group{ID: 1, First: true, EndGroup: true, Priority: 128})
				check(err)
				check(g.Send(0, payload, func(n int, err error) {
					check(err)
					if n != len(payload) {
						t.Errorf("sent %d", n)
					}
					sent++
				}))
				check(g.Finish())
				check(pub.Finish())
			},
			OnSubscribed: func(_ zmoq.Subscription, err error) { check(err) },
			OnObject: func(_ zmoq.Delivery, m zmoq.Object) {
				if m.Size != uint64(len(want)) || !m.EndGroup || m.Group.ID != 1 {
					t.Errorf("object %+v", m)
				}
			},
			OnData: func(_ zmoq.Delivery, p []byte) int {
				if !bytes.HasPrefix(want[offset:], p) {
					t.Error("unexpected payload")
					return 0
				}
				offset += len(p)
				return len(p)
			},
			OnEnd: func(_ zmoq.Delivery, err error) {
				check(err)
				if offset != len(want) {
					t.Errorf("got %d", offset)
				}
				complete++
			},
			OnDone: func(_ zmoq.Subscription, err error) {
				check(err)
				finished++
				if finished == 2 {
					stopped = true
					cancel()
				}
			},
			OnClose: func(_ zmoq.Session, err error) { check(err) },
		}}
	}
	tc, err := localcert.New(Host)
	Check(t, err)
	rt := start(tc, endpoint("server", "client"), endpoint("client", "server"))
	err = rt.Run(ctx)
	stopped = true
	if err != nil && err != context.Canceled || ready != 2 || sent != 2 || complete != 2 || finished != 2 {
		t.Fatalf("run %v ready %d sent %d complete %d done %d", err, ready, sent, complete, finished)
	}
}
