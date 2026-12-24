# Using zmoq

`code.hybscloud.com/zmoq` implements Media over QUIC Transport (MOQT) draft 23. Either peer can publish and subscribe in one session.

## Caller guides

[Run the example](README.md#run-locally) · [Open a session](agents/session.md) · [Choose a request](agents/README.md) · [Read history](agents/history.md) · [Share a relay](agents/relay.md)

## Ownership

Use zmoq handles on the binding’s `urex` owner. Keep callbacks nonblocking. Never drive the runtime recursively.

| At the call site | Next action |
| --- | --- |
| Start a request in `OnReady` | Check the return error for local admission and the [decision callback](agents/README.md#choose-a-request) for peer acceptance. |
| Receive an offer | Accept or reject it once. Discard deferred work on `OnWithdraw`. |
| `Subgroup.Send` returns an error | You retain the payload. No result follows. For `iox.ErrWouldBlock`, retry on [`OnCapacity`](agents/delivery.md#who-retries). |
| `Subgroup.Send` returns `nil` | `zmoq` owns retries. Keep the payload immutable until the single result. Count accepted bytes even on error. |
| Receive an object | Copy bytes and properties you keep beyond the callback. After a short `OnData` count, call [`Delivery.Resume`](agents/delivery.md#receive-one-object) when the sink has room. |

## Compose application logic

Choose the roles each operation needs. Design each step so its local state and result show what has completed, who owns the remaining work, and when to continue.

- Use [iox](https://code.hybscloud.com/iox) to account for I/O progress before deciding whether to continue, wait, or stop.
- Use [kont](https://code.hybscloud.com/kont) to represent suspended work as a continuation that one owner can resume once or discard.
- Use [tempo](https://code.hybscloud.com/tempo) to track what past events still require or permit.
- Use [cove](https://code.hybscloud.com/cove) to check whether the current context satisfies an action’s requirements.
- Use [takt](https://code.hybscloud.com/takt) to dispatch effects and route completions back to the waiting computation.
- Use [sess](https://code.hybscloud.com/sess) to specify the order and types of messages each participant may send or receive.

See [Guard a status update](agents/status.md) for a worked example.

For complex protocols, use [Koto](https://code.hybscloud.com/Koto) as a reasoning language and intermediate representation to verify endpoint behavior and compile supported operations to Go.

## Verify

Use Go 1.27+ on [Linux 6.18+ (amd64 or arm64)](README.md#platform-support) with UDP loopback and `io_uring` enabled. Run the example from the module root.

```sh
GOWORK=off go run ./examples/loopback
```

Expect `demo/status: ready`. For changes to zmoq itself, see [contributor checks](agents/verification.md).
