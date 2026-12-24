# zmoq

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zmoq.svg)](https://pkg.go.dev/code.hybscloud.com/zmoq)
[![CI](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zmoq/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zmoq)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

纯 Go 实现的 Media over QUIC，设计兼顾低延迟与能效。

## 概述

`zmoq` 是一个通过 QUIC 传输实时音视频和数据的 Go 库，实现了 [Media over QUIC Transport（MOQT）第 23 版草案](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html)。

轨道是一个有名称的对象序列，对象可以是视频帧，也可以是状态更新。在同一条连接上，双方都可以发布、发现和订阅轨道。

例如，播放器加入直播后，可以通过另一条流获取先前的视频帧。如果处理这些帧需要更多时间，播放器可以单独暂停历史数据流，继续接收实时视频。

在 Linux 上，[urex](https://pkg.go.dev/code.hybscloud.com/urex) 事件循环通过 `io_uring` 处理网络 I/O。传输事件、权限变更或截止时间到来时，事件循环会恢复相应的处理。空闲会话无需定期轮询。

[在本机运行](#在本机运行) · [运行中继](#运行中继) · [启动服务器](#在-urex-上启动服务器) · [调用指南](agents/README.md)

## 安装

使用 Go 1.27 或更高版本，在应用的模块目录下运行以下命令。

```sh
go get code.hybscloud.com/zmoq
```

## 在本机运行

[回环示例](examples/loopback/main_linux.go)演示了发布方向订阅方发送一次状态更新的过程。示例会生成临时 TLS 证书，双方在同一个进程中运行，共用一个 UDP 套接字。

示例需要[在 amd64 或 arm64 上运行 Linux 6.18 或更高版本](#平台支持)，并启用 `io_uring`。请在 `zmoq` 仓库根目录下运行示例。

```sh
GOWORK=off go run ./examples/loopback
```

订阅方收到完整的对象后，示例会输出 `demo/status: ready`。`demo` 是命名空间，`status` 是轨道名，第一个对象的载荷是 `ready`，共 5 个字节。

## 订阅轨道

在自己的应用中，可以用传给 `OnReady` 的会话 `s` 订阅同一条轨道。

```go
track := zmoq.Track{Namespace: []string{"demo"}, Name: "status"}
sub, err := s.Subscribe(track)
```

如果 `err == nil`，表示 `zmoq` 已在本地受理请求。请保留 `sub`，以便更新或取消订阅。如果 `Subscribe` 返回 `iox.ErrWouldBlock`，请等到 `OnCapacity` 通知后再重试。

`OnSubscribed` 会报告发布方的决定。如果发布方接受了请求，`OnDone` 会在订阅结束时报告最终结果。

通过流接收对象时，`OnObject` 和 `OnEnd` 分别标记每个对象的开始和结束。两者之间，`OnData` 分块传递载荷。请在回调返回前复制需要保留的数据，并返回已消费的字节数。

例如，如果 `OnData` 收到 `ready`，但应用只处理了 `re`，就返回 `2`。这只会暂停当前流。等有空间接收剩余数据时，在[会话所属的事件循环](AGENTS.md#ownership)中调用 `Delivery.Resume()`，继续读取 `ady`。

## 发布对象

发布方在 `OnSubscribe` 中收到对 `demo/status` 的订阅请求。要提供这条轨道的数据，先调用 `Offer.Accept` 接受请求，再调用 `Publication.OpenSubgroup` 打开一条流。

在回环示例中，发布方调用 `Subgroup.Send`，将 `ready` 作为组 1中 ID 为 0 的对象发送。返回值决定由应用还是 `zmoq` 负责重试。

| 结果 | 下一步 |
| --- | --- |
| `Send` 返回 `iox.ErrWouldBlock` | 本次调用不会触发结果回调。请保留载荷，收到 `OnCapacity` 通知后，如果仍需发送，就重试整个对象。 |
| `Send` 返回 `nil` | 结果回调只会触发一次。在此之前，请保持载荷不变。短写时由 `zmoq` 续写。 |
| 结果回调收到 `(2, err)`，且 `err != nil` | 流结束前，本地传输层已接收 `re`。不要重发这两个字节。 |

字节数反映的是本地发送进度。如需确认对端已收到对象，请在应用层使用应答机制。

[传输指南](agents/delivery.md)介绍了流的生命周期和重试规则。[状态更新示例](agents/status.md)进一步说明了发送 `ready` 期间权限发生变化时该如何处理。

## 获取历史对象

在一条轨道内，组 ID 和对象 ID 共同标识一个对象。如果发布方保留了历史数据，就可以用 `Fetch` 请求指定范围内的对象。例如，下面的 `Between` 过滤器选取组 7中 ID 从 0 到 9 的对象，包含两个端点。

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

与调用 `Subscribe` 时一样，先检查 `err`。发布方在 `OnFetch` 中调用 `Offer.AcceptFetch` 或 `Offer.Reject` 作出响应。

`history` 和实时订阅使用相同的对象回调。数据可能在发布方答复前到达。请等到 `OnSubscribed` 确认请求已被接受，且 `OnEnd` 报告对应对象接收成功后，再使用该对象。对于已接受的请求，`OnDone` 会在请求结束时通知订阅方。

要在一次订阅中[同时获取历史和实时数据](agents/history.md)，请在调用 `SubscribeWith` 时设置 `Options.Fill`。

## 运行中继

多个订阅方关注同一条轨道时，可以通过[中继](agents/relay.md)共享上游订阅。中继为这条轨道的每个发布方建立一个上游订阅，并为每个订阅方维护独立的有界队列。对于历史数据请求，中继直接转发给发布方，不缓存媒体数据。

要运行[中继服务示例](cmd/zmoqd)，请准备 PEM 格式的证书和私钥，然后在仓库根目录执行以下命令。

```sh
GOWORK=off go run ./cmd/zmoqd -cert server.crt -key server.key
```

默认情况下，`zmoqd` 监听 `127.0.0.1:4433`，路径为 `/live`。所有已连接的客户端都可以在 `demo` 命名空间下发布和订阅轨道。监听非回环地址时，必须通过 `-client-ca` 指定受信任的 CA，以验证客户端证书。

如需冗余发布，可用 `-publishers 2` 允许每条轨道有两个发布方，也可以在 Go 中将 `relay.Options.Publishers` 设为 `2`。中继会滤除近期重复的对象。只要还有其他发布方可用，订阅就会继续。

## 在 urex 上启动服务器

要在 Go 应用中直接提供轨道数据，可以使用[原生 QUIC 绑定](native)。它在 `urex` 事件循环上运行 [zqic](https://pkg.go.dev/code.hybscloud.com/zqic)。请在 `cfg.TLS` 中配置服务器证书，并设置 `cfg.Session.Handler.OnSubscribe` 来处理订阅请求。

例如，在 `func serve(ctx context.Context, cfg native.Config) error` 中，可以用以下代码将 UDP 套接字绑定到 `127.0.0.1:4433`，准备接受一个入站连接，然后启动事件循环。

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

`BindFD` 成功后，套接字由运行时接管。每个连接都需要单独调用一次 `Prepare`。有关如何主动建立连接、接受后续连接和关闭会话，请参阅[会话指南](agents/session.md)。

## 平台支持

协议核心和[中继](relay)都是可移植的 Go 包。原生 QUIC 和 WebTransport 绑定要求使用 amd64 或 arm64 架构，运行 Linux 6.18 或更高版本并启用 `io_uring`。默认的 arm64 构建要求处理器支持 FEAT_LSE2。

两种绑定均支持子组流和尽力而为的数据报传输。

- 原生 QUIC 使用 TLS 1.3，ALPN 为 `moqt-23`。即使轨道只使用流，双方也必须协商启用 QUIC DATAGRAM。部署前，请与对端[验证双向请求更新](agents/verification.md#native-interoperability)。
- 实验性的 [WebTransport 绑定](webtransport)通过 [zh3](https://pkg.go.dev/code.hybscloud.com/zh3) 在 WebTransport 第 17 版草案上协商 `moqt-23`。如果订阅要求在 FIN 之后执行子组超时限制，该绑定会拒绝订阅。

[API 约定](AGENTS.md) · [基准测试与能耗测量](BENCHMARKS.md)

## 许可证

[MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
