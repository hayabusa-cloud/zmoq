# zmoq

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zmoq.svg)](https://pkg.go.dev/code.hybscloud.com/zmoq)
[![CI](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zmoq/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zmoq)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

Media over QUIC in pure Go, designed for low latency and energy efficiency.

## Overview

`zmoq` is a Go library for streaming live media and data over QUIC. It implements [Media over QUIC Transport (MOQT) draft 23](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html).

A *track* is a named sequence of objects, such as video frames or status updates. Either peer can publish, discover, and subscribe to tracks on the same connection.

For example, a video player can join a live broadcast and fetch earlier frames on a separate stream. If it needs time to process those frames, it can pause the history stream without interrupting live delivery.

On Linux, the [urex](https://pkg.go.dev/code.hybscloud.com/urex) event loop handles network I/O through `io_uring`. It resumes work in response to transport events, permission changes, and deadlines. Idle sessions need no periodic polling.

[Run locally](#run-locally) · [Run a relay](#run-a-relay) · [Start a server](#mount-a-server-on-urex) · [Caller guides](agents/README.md)

## Installation

With Go 1.27 or later, run the following command in your application’s module.

```sh
go get code.hybscloud.com/zmoq
```

## Run locally

The [loopback example](examples/loopback/main_linux.go) sends one status update from a publisher to a subscriber. It creates a temporary TLS certificate and runs both peers in one process on a single UDP socket.

The example requires [Linux 6.18 or later on amd64 or arm64](#platform-support) with `io_uring` enabled. Run it from the root of the `zmoq` repository.

```sh
GOWORK=off go run ./examples/loopback
```

Once the subscriber receives the complete object, the example prints `demo/status: ready`. The track `status` belongs to the `demo` namespace. Its first object carries the five-byte payload `ready`.

## Subscribe to a track

In your application, `OnReady` receives a session `s`. Use it to subscribe to the same track.

```go
track := zmoq.Track{Namespace: []string{"demo"}, Name: "status"}
sub, err := s.Subscribe(track)
```

If `err == nil`, `zmoq` has accepted the request locally. Keep `sub` to update or cancel the subscription. If `Subscribe` returns `iox.ErrWouldBlock`, retry on `OnCapacity`.

`OnSubscribed` reports the publisher’s decision. If the publisher accepts, `OnDone` reports the final outcome when the subscription ends.

On a stream, `OnObject` and `OnEnd` mark the boundaries of each object. Between them, `OnData` delivers the payload in chunks. Copy any bytes you need to keep and return the number you consumed.

For example, if `OnData` offers `ready` and you consume only `re`, return `2`. This pauses just that stream. When you have room, call `Delivery.Resume()` on the [session’s event loop](AGENTS.md#ownership) to continue reading `ady`.

## Publish an object

The publisher receives the request for `demo/status` in `OnSubscribe`. To serve the track, accept the request with `Offer.Accept`, then open a stream with `Publication.OpenSubgroup`.

In the loopback example, `Subgroup.Send` submits `ready` as object 0 in group 1. Its return value tells you whether your application or `zmoq` handles retries.

| Result | Next action |
| --- | --- |
| `Send` returns `iox.ErrWouldBlock` | No result callback follows. Keep the payload and retry the whole object on `OnCapacity` if still needed. |
| `Send` returns `nil` | Keep the payload unchanged until the single result callback. `zmoq` handles short writes. |
| The callback reports `(2, err)` with `err != nil` | The local transport accepted `re` before the stream ended. Do not resend those two bytes. |

The byte count measures local progress. To confirm receipt, use an application-level acknowledgment.

The [delivery guide](agents/delivery.md) covers stream lifetimes and retries. The [status example](agents/status.md) shows how to handle a permission change while sending `ready`.

## Retrieve earlier objects

A group ID and an object ID locate each object within a track. If the publisher keeps a history, you can request a range with `Fetch`. For example, the `Between` filter below selects objects 0 through 9 in group 7, including both endpoints.

```go
history, err := s.Fetch(track, zmoq.Options{
	Priority: 128,
	Filter: zmoq.Filter{
		Mode:  zmoq.Between,
		Start: zmoq.Location{Group: 7, Object: 0},
		End:   zmoq.Location{Group: 7, Object: 9},
	},
})
```

Check `err` as you would for `Subscribe`. The publisher responds to `OnFetch` with `Offer.AcceptFetch` or `Offer.Reject`.

The `history` request uses the same object callbacks as a live subscription. Data can arrive before the publisher responds. Treat each object as provisional until `OnSubscribed` confirms acceptance and `OnEnd` reports success for that object. `OnDone` marks the end of an accepted fetch.

To [combine history and live delivery](agents/history.md) in one subscription, set `Options.Fill` when calling `SubscribeWith`.

## Run a relay

When several subscribers follow the same track, a [relay](agents/relay.md) shares one upstream subscription per publisher and gives each subscriber a bounded queue. It forwards history requests to the publisher without caching media.

To run the [sample broker](cmd/zmoqd) from the repository root, supply a certificate and private key in PEM format.

```sh
GOWORK=off go run ./cmd/zmoqd -cert server.crt -key server.key
```

By default, `zmoqd` listens on `127.0.0.1:4433` at `/live`. All connected peers can publish and subscribe under `demo`. To listen on a non-loopback address, specify `-client-ca` so the broker can verify client certificates.

For redundancy, allow two publishers per track with `-publishers 2` or set `relay.Options.Publishers` to `2` in Go. The relay suppresses recent duplicates and keeps subscriptions open while another publisher remains available.

## Mount a server on urex

To serve tracks directly from a Go application, use the [native QUIC binding](native). It runs [zqic](https://pkg.go.dev/code.hybscloud.com/zqic) on the `urex` event loop. Configure `cfg.TLS` with the server certificate and set `cfg.Session.Handler.OnSubscribe` to handle subscriptions.

For example, use the following code in `func serve(ctx context.Context, cfg native.Config) error` to bind a UDP socket to `127.0.0.1:4433`, prepare for one incoming connection, and start the event loop.

```go
b, err := native.NewBinding(native.Options{Connections: 1})
if err != nil {
	return err
}
handler := urex.Apply(urex.NoopHandler{}, b.Middleware())
opts := urex.DefaultRuntimeOptions()
opts.Options = append(opts.Options, func(o *uring.Options) {
	o.Entries = uring.EntriesPico
	o.LockedBufferMem = 1 << 18
})
rt, err := urex.NewRuntime(handler, opts)
if err != nil {
	return err
}
defer rt.Shutdown()

socket, err := sock.ListenUDP4(&sock.UDPAddr{IP: sock.IPv4LoopBack, Port: 4433})
if err != nil {
	return err
}
if err := b.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}

cfg.Server = true
opening, err := b.Prepare(cfg)
if err != nil {
	return err
}
if err := b.Accept(opening); err != nil {
	_ = opening.Close()
	return err
}
return rt.Run(ctx)
```

Once `BindFD` succeeds, the runtime owns the socket. Call `Prepare` once per connection. The [session guide](agents/session.md) covers dialing a peer, accepting additional connections, and shutting down.

## Platform support

The protocol core and [relay](relay) are portable Go packages. The native QUIC and WebTransport bindings require Linux 6.18 or later on amd64 or arm64 with `io_uring` enabled. Default arm64 builds require FEAT_LSE2.

Both bindings support subgroup streams and best-effort datagrams.

- Native QUIC uses TLS 1.3 with ALPN `moqt-23`. Both peers must negotiate QUIC DATAGRAM, even for stream-only tracks. Before deployment, [verify request updates in both directions](agents/verification.md#native-interoperability) with your peer.
- The experimental [WebTransport binding](webtransport) negotiates `moqt-23` over WebTransport draft 17 via [zh3](https://pkg.go.dev/code.hybscloud.com/zh3). It declines subscriptions that require a subgroup timeout after FIN.

[API contracts](AGENTS.md) · [Benchmarks and energy measurement](BENCHMARKS.md)

## License

[MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
