# Open a session

Use [native QUIC](#native-quic) for a direct connection or [WebTransport](#webtransport) over HTTP/3. Both negotiate `moqt-23` and run callbacks on one `urex` owner. Choose native QUIC if a subgroup needs a delivery timeout after FIN.

Before preparing either binding, configure `zmoq.Config.Handler`. Use `AuthorizeSetup` for peer setup tokens and `Authorize` for requests and updates. Without the corresponding check, the endpoint rejects nonempty token lists. If permission can change during delivery, install [`Allow`](status.md#keep-revocation-final).

Closing the session in `Authorize` stops the current offer or update. `OnWithdraw` applies only to undecided offers you have received. If you close the session in `OnFill` during an update, `zmoq` skips `OnChange` and still reports the writer’s result in `OnFetchClosed`.

## Native QUIC

The [server example](../README.md#mount-a-server-on-urex) mounts [`code.hybscloud.com/zmoq/native`](../native) on `urex`. The [loopback example](../examples/loopback/main_linux.go) adds a client. Configure TLS 1.3, ALPN `moqt-23` and QUIC DATAGRAM on both peers. Even a stream-only session fails with `zqic.ErrDatagramUnsupported` before `OnReady` if the peer lacks DATAGRAM support.

1. Create `b` with `native.NewBinding`. Size `Options.Connections` for pending openings and live connections together. Mount `b.Middleware()` before starting the runtime.
2. Bind a UDP socket. For a client, use a concrete IP in the peer’s address family or `Dial` will return `zqic.ErrDatagramPath`. Call `b.BindFD(fd)` to transfer ownership to the runtime. If `BindFD` fails, close the socket yourself.
3. Call `b.Prepare(cfg)` once per connection outside the I/O path. Supply `cfg.TLS` and `cfg.Session.Handler`. For a server, set `cfg.Server`. Nonempty `Authority` and `Path` constrain the client’s SETUP.
4. Call `b.Accept(o)` for one incoming connection or `b.Dial(peer, o)` for an outgoing one. Success consumes the opening. On failure, reuse it on the same binding or call `o.Close()`.

If all connection slots are occupied, wait for a connection to retire. [`OnCapacity`](delivery.md#who-retries) covers operations within an existing session.

## WebTransport

The experimental [`code.hybscloud.com/zmoq/webtransport`](../webtransport) binding (imported as `wt`) uses WebTransport draft 17 over zh3. Create one binding per CONNECT with `wt.NewBinding(cfg, server, allow)`. Mount its middleware alongside zh3’s on the same owner. Set `zh3.Config.WebTransport` to the binding’s `Handler()`.

| Peer | Action |
| --- | --- |
| Client | In `OnSettings`, call `wt.Connect(c, authority, path, origin)` when the peer’s settings permit it. |
| Server | Check the path and origin in `allow`. In `OnHeaders`, call `wt.Accept(x)` only for an authorized WebTransport CONNECT. |

The [binding test](../webtransport/binding_linux_test.go) shows both sides. Keep the CONNECT exchange open while the request is pending or accepted.

A rejected CONNECT never reaches `OnReady`. On a final non-`2xx` response, call `x.Finish(nil)` in the client’s `OnHeaders` to close the request side. Read the body in `OnData` even if `Finish` returns `zh3.ErrClosed` because the peer stopped the writer. `OnEnd` completes only the receive direction. An open request still occupies a slot.

## Session lifecycle

Handle immediate errors at the call site. After admission, use the session callbacks.

| Event | Action |
| --- | --- |
| Setup fails before `OnReady` | Release opening state in `OnOpenError`, or `OnClose` if `OnOpenError` is unset. |
| `OnReady` | Local SETUP has been submitted and peer SETUP validated. Start [requests](README.md#choose-a-request). |
| `OnGoAway` | Stop opening requests and drain existing work. |

## Close

Use `Session.GoAway(uri, ms)` to ask the peer to drain. Only the server can supply a URI. A successful call queues the hint. If the write fails and ends the session, `OnClose` reports the write error.

Once `Session.Close()` starts shutdown, subgroup and FETCH resets return `zmoq.ErrClosed`. Keep the owner running until outstanding sends settle and `OnClose` runs. A send that failed before shutdown keeps its error. If you close first, the result reports `zmoq.ErrClosed` and includes any payload bytes the transport accepts while the write is pending.
