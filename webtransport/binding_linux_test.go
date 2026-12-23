// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package webtransport_test

import (
	"crypto/tls"
	"testing"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh3"
	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/bindingtest"
	wt "code.hybscloud.com/zmoq/webtransport"
)

func TestRequests(t *testing.T)       { run(t, bindingtest.Requests) }
func TestActiveTimeout(t *testing.T)  { run(t, bindingtest.ActiveTimeout) }
func TestFillCapacity(t *testing.T)   { run(t, bindingtest.FillCapacity) }
func TestFetchRejection(t *testing.T) { run(t, bindingtest.FetchRejection) }
func TestFetchReset(t *testing.T)     { run(t, bindingtest.FetchReset) }
func TestLive(t *testing.T)           { run(t, bindingtest.Exchange) }
func TestDatagram(t *testing.T)       { run(t, bindingtest.Datagram) }

func run(t *testing.T, exchange func(*testing.T, bindingtest.Start)) {
	b, err := zh3.NewBinding(zh3.Options{Connections: 2, SendBuffer: 1024})
	bindingtest.Check(t, err)
	// The runtime mounts both drivers before the first packet.
	exchange(t, func(tc *tls.Config, server, client zmoq.Config) *urex.Runtime {
		srv, err := wt.NewBinding(server, true, func(path, origin string) bool { return path == "/live" && origin == "https://"+bindingtest.Host })
		bindingtest.Check(t, err)
		cli, err := wt.NewBinding(client, false, nil)
		bindingtest.Check(t, err)
		rt := bindingtest.Runtime(t, urex.Chain(b.Middleware(), srv.Middleware(), cli.Middleware()), b.BindFD)
		s, err := b.Prepare(zh3.Config{TLS: tc, Server: true, WebTransport: srv.Handler(), OnHeaders: func(x zh3.Exchange, _ []zh3.Field, _ bool) {
			if err := wt.Accept(x); err != nil {
				t.Error(err)
			}
		}})
		bindingtest.Check(t, err)
		_, err = b.Accept(s)
		bindingtest.Check(t, err)
		c, err := b.Prepare(zh3.Config{TLS: tc, WebTransport: cli.Handler(), OnSettings: func(c *zh3.Conn, _ zh3.Settings) {
			_, err := wt.Connect(c, bindingtest.Host, "/live", "https://"+bindingtest.Host)
			if err != nil {
				t.Error(err)
			}
		}})
		bindingtest.Check(t, err)
		_, err = b.Dial(b.LocalAddr(), c)
		bindingtest.Check(t, err)
		return rt
	})
}
