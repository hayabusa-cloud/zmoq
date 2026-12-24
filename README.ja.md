# zmoq

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zmoq.svg)](https://pkg.go.dev/code.hybscloud.com/zmoq)
[![CI](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zmoq/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zmoq)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

低遅延とエネルギー効率を重視し、純粋な Go で実装した Media over QUIC です。

## 概要

`zmoq` は、QUIC 上で映像や音声、データをリアルタイムに配信するための Go ライブラリです。[Media over QUIC Transport（MOQT）ドラフト 23](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html) を実装しています。

トラックとは、動画のフレームやステータス更新など、一連のオブジェクトに名前を付けたものです。1 つの接続で、どちらの側からもトラックの配信、探索、購読ができます。

例えば、動画プレーヤーはライブ配信の受信を開始すると同時に、別のストリームで過去のフレームを取得できます。過去のフレームの処理に時間がかかる場合は、ライブ配信の受信を続けながら、履歴用のストリームだけを一時停止できます。

Linux では、[urex](https://pkg.go.dev/code.hybscloud.com/urex) のイベントループが`io_uring` でネットワーク I/O を処理します。トランスポートのイベント、権限の変更、期限の到来をきっかけに処理を再開するため、アイドル状態のセッションを定期的にポーリングする必要はありません。

[ローカルで実行](#ローカルで実行する) · [中継サーバーの起動](#中継サーバーを起動する) · [サーバーの起動](#urex-上でサーバーを起動する) · [利用ガイド](agents/README.md)

## インストール

Go 1.27 以降を使い、アプリケーションのモジュールディレクトリで次のコマンドを実行します。

```sh
go get code.hybscloud.com/zmoq
```

## ローカルで実行する

[ループバックのサンプル](examples/loopback/main_linux.go)では、配信側から購読側にステータス更新を 1 件送信します。実行時に一時的な TLS 証明書を生成し、同じプロセス内で双方が 1 つの UDP ソケットを共有します。

このサンプルには、`io_uring` を有効にした [amd64 または arm64 上の Linux 6.18 以降](#対応環境)が必要です。`zmoq` リポジトリのルートから次のコマンドを実行します。

```sh
GOWORK=off go run ./examples/loopback
```

購読側がオブジェクトを最後まで受信すると、`demo/status: ready` と表示されます。`demo` は名前空間、`status` はトラック名です。最初のオブジェクトには、5 バイトのペイロード `ready` が含まれます。

## トラックを購読する

アプリケーションで同じトラックを購読するには、`OnReady` に渡されるセッション `s` を使います。

```go
track := zmoq.Track{Namespace: []string{"demo"}, Name: "status"}
sub, err := s.Subscribe(track)
```

`err == nil` なら、`zmoq` がローカルで要求を受け付けています。購読の変更やキャンセルに使うため、`sub` を保持しておきます。`Subscribe` が `iox.ErrWouldBlock` を返した場合は、`OnCapacity` の通知を待って再試行します。

配信側が要求を受け入れたかどうかは `OnSubscribed` で分かります。受理された購読が終了すると、`OnDone` が最終結果を通知します。

ストリーム上では、`OnObject` と `OnEnd` が各オブジェクトの受信開始と終了を示します。ペイロードはその間に `OnData` で受け取ります。後で使うデータはコールバック内でコピーし、消費したバイト数を返します。

例えば、`OnData` で `ready` を受け取り、`re` だけを処理したとします。ここで `2` を返すと、そのストリームだけが一時停止します。受信に余裕ができたら、[セッションを管理するイベントループ](AGENTS.md#ownership)上で `Delivery.Resume()` を呼び出し、残りの `ady` を読み取ります。

## オブジェクトを配信する

配信側は `OnSubscribe` で `demo/status` の購読要求を受け取ります。トラックを配信するには、`Offer.Accept` で要求を受け入れ、`Publication.OpenSubgroup` でストリームを開きます。

ループバックのサンプルでは、`Subgroup.Send` で `ready` をグループ 1 のオブジェクト 0 として送信します。再試行をアプリケーションと `zmoq` のどちらが担当するかは、戻り値で決まります。

| 結果 | 次の操作 |
| --- | --- |
| `Send` が `iox.ErrWouldBlock` を返す | この呼び出しに対する結果の通知はありません。ペイロードを保持し、`OnCapacity` の時点でまだ送信が必要なら、オブジェクト全体の送信を再試行します。 |
| `Send` が `nil` を返す | 結果のコールバックは 1 回だけ呼ばれます。それまでペイロードを変更しないでください。部分書き込みの続きは `zmoq` が処理します。 |
| コールバックが `(2, err)` を受け取り、`err != nil` | ストリームが終了する前にローカルのトランスポートが `re` を受け取っています。この 2 バイトは再送しないでください。 |

バイト数はローカルでの送信の進捗を示します。相手側での受信を確認するには、アプリケーション層で応答を返すようにします。

[配信ガイド](agents/delivery.md)では、ストリームのライフサイクルと再試行の手順を説明します。[ステータス更新の例](agents/status.md)では、`ready` の送信中に権限が変わった場合の対処方法を示します。

## 過去のオブジェクトを取得する

トラック内の各オブジェクトは、グループ ID とオブジェクト ID の組み合わせで識別します。配信元が履歴を保持している場合は、`Fetch` で範囲を指定して取得できます。例えば、次の `Between` フィルターは、グループ 7 のうち、オブジェクト ID が 0 以上 9 以下のものを選択します。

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

`Subscribe` と同様に `err` を確認します。配信側は `OnFetch` で `Offer.AcceptFetch` または `Offer.Reject` を呼び出して応答します。

`history` のオブジェクトもライブ配信と同じコールバックで受け取ります。配信側の応答より先にデータが届くことがあるため、`OnSubscribed` で要求の受理を、`OnEnd` で各オブジェクトの受信成功を確認してから、そのオブジェクトを使います。受理された要求の終了は `OnDone` が通知します。

1 回の購読で[履歴とライブ配信を組み合わせる](agents/history.md)には、`SubscribeWith` を呼び出す際に `Options.Fill` を設定します。

## 中継サーバーを起動する

複数のクライアントが同じトラックを購読しても、[中継サーバー](agents/relay.md)から各配信元への購読は 1 件で済みます。購読者ごとにキューの長さを制限し、履歴の要求は配信元に転送します。メディアはキャッシュしません。

[サンプルの中継サーバー](cmd/zmoqd)を起動するには、PEM 形式の証明書と秘密鍵を用意し、リポジトリのルートで次のコマンドを実行します。

```sh
GOWORK=off go run ./cmd/zmoqd -cert server.crt -key server.key
```

デフォルトでは、`zmoqd` は `127.0.0.1:4433` で待ち受け、パスは `/live` です。接続したすべてのクライアントが `demo` 配下のトラックを配信、購読できます。ループバック以外のアドレスで待ち受ける場合は、クライアント証明書を検証するために `-client-ca` を指定する必要があります。

配信元を冗長化するには、`-publishers 2` を指定するか、Go で `relay.Options.Publishers` を `2` に設定し、トラックごとに 2 つの配信元を許可します。中継サーバーは直近の重複オブジェクトを除外し、他の配信元が残っている限り購読を維持します。

## urex 上でサーバーを起動する

Go アプリケーションから直接トラックを配信するには、[ネイティブ QUIC バインディング](native)を使います。このバインディングは `urex` のイベントループ上で [zqic](https://pkg.go.dev/code.hybscloud.com/zqic) を実行します。`cfg.TLS` にサーバー証明書を指定し、購読要求を処理する `cfg.Session.Handler.OnSubscribe` を設定します。

例えば、`func serve(ctx context.Context, cfg native.Config) error` の本体を次のように記述します。UDP ソケットを `127.0.0.1:4433` にバインドし、接続を 1 件受け付ける準備をしてからイベントループを開始します。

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

`BindFD` が成功すると、ソケットの所有権がランタイムに移ります。`Prepare` は接続ごとに 1 回呼び出します。接続の開始、追加の接続の受け付け、終了処理については[セッションガイド](agents/session.md)を参照してください。

## 対応環境

プロトコルのコアと[中継機能](relay)は、プラットフォームに依存しない Go パッケージです。ネイティブ QUIC と WebTransport のバインディングには、amd64 または arm64 上で `io_uring` を有効にした Linux 6.18 以降が必要です。arm64 のデフォルトビルドには FEAT_LSE2 が必要です。

どちらのバインディングも、サブグループストリームとベストエフォート型のデータグラムに対応しています。

- ネイティブ QUIC は TLS 1.3 を使用し、ALPN に `moqt-23` を指定します。ストリームのみを使うトラックでも、両端で QUIC DATAGRAM の使用に合意する必要があります。導入前に、接続先との間で[要求を双方向に更新できることを確認してください](agents/verification.md#native-interoperability)。
- 実験的な [WebTransport バインディング](webtransport)は、[zh3](https://pkg.go.dev/code.hybscloud.com/zh3) を介して WebTransport ドラフト 17 上で `moqt-23` をネゴシエートします。FIN 後のサブグループタイムアウトが必要な購読は拒否します。

[API の契約](AGENTS.md) · [ベンチマークと消費エネルギーの測定](BENCHMARKS.md)

## ライセンス

[MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
