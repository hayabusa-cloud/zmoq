# Guard a status update

The [loopback publisher](../examples/loopback/main_linux.go) sends `ready` on `demo/status`. Use the [application packages](../AGENTS.md#compose-application-logic) from `code.hybscloud.com` to defer acceptance until a local checker grants access. The owner can serve other requests while it waits.

## Keep revocation final

Model one publication’s permission as a `tempo.Residual`. The zero value denies access. A grant enables access until revocation, which is final.

```go
type permission uint8

const (
	undecided permission = iota
	granted
	revoked
)

func (p permission) Step(allowed bool) permission {
	if !allowed || p == revoked {
		return revoked
	}
	return granted
}

func (p permission) Observe() bool { return p == granted }
```

Define the guard before building the server handler. Add `Allow: allow,` to its `zmoq.Handler` literal before calling `Prepare`. For concurrent publications, look up each decision by `Attempt.Publication`.

```go
var current permission
var allow cove.Req[zmoq.Attempt] = func(zmoq.Attempt) bool {
	return current.Observe()
}
```

## Wait for a local decision

Keep the track check in `OnSubscribe` and save `s := o.Session()` for later revocation. The loopback helper `publish` accepts the offer immediately, so move its call into `decide`. Each offer gets one `sess` pair and one receive suspended by `takt.Step`.

```go
owner, checker := sess.New()
_, pending := takt.Step(kont.ExprPerform(sess.Recv[bool]{}))
decide := func() {
	if pending == nil {
		return
	}
	allowed, next, err := sess.Advance(owner, pending)
	pending = next
	if err == iox.ErrWouldBlock {
		return
	}
	if err != nil {
		fail(err)
		return
	}
	current = current.Step(allowed)
	if !current.Observe() {
		fail(o.Reject(1, "access denied"))
		return
	}
	fail(publish(o, fail))
}
```

On the owner, associate `decide` with the offer before starting the checker. Call `decide()` once to pick up an early reply. An empty queue leaves the receive pending and returns control to `urex`.

For example, the checker grants access with one message.

```go
_, reply := takt.Step(kont.ExprPerform(sess.Send[bool]{Value: true}))
_, remaining, sendErr := sess.Advance(checker, reply)
```

When `sendErr == nil` and `remaining == nil`, notify the owner to call `decide()` again. On `iox.ErrWouldBlock`, the checker retains `remaining`. A checker on another goroutine needs a separate notification mechanism. Only the owner may call `urex.Driver.Wake` or use zmoq handles.

A successful receive clears `pending`. In `OnWithdraw`, if `pending != nil`, call `pending.Discard()` and set `pending = nil`. Retire the pair after either outcome. Late notifications then have no effect.

## Check the result

After [`Subgroup.Send`](delivery.md#send-one-object) returns `nil`, `zmoq` checks `Allow` on each attempt. If the transport accepts `re` and stalls, the next check sees `Attempt.Accepted == 2`. Counts exclude framing. Keep all five bytes unchanged until the [single result](delivery.md#who-retries).

Deliver revocation as a separate event for the active publication. On the owner, update the permission before waking blocked sends.

```go
current = current.Step(false)
s.Recheck()
```

| What happens next | Result |
| --- | --- |
| Permission holds and the stream becomes writable | `zmoq` resumes at `ady`. A complete write reports `(5, nil)`. |
| The owner revokes access before the next write | `zmoq` resets the stream. With no further progress the result is `(2, zmoq.ErrDenied)`. |
| `Allow` closes the session | No new write starts. The result includes any bytes an outstanding write accepts, with `zmoq.ErrClosed`. |
| A transport error ends the write first | The result keeps the accepted count and transport error, even if permission changes before the callback. |

Rechecks coalesce until the sender runs. A recheck can stop a blocked send, but only the transport can restore write credit.

`Publication.Datagram` returns `zmoq.ErrDenied` immediately if `Allow` denies the send. If the callback closes the session or ends the publication, `Datagram` returns `zmoq.ErrClosed`. Neither case submits the object or schedules a retry.
