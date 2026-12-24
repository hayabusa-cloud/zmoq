# Send and receive objects

Track each incoming object by its `Delivery` and each outgoing stream by its `Subgroup`. A short read pauses one stream. Once a send is admitted, `zmoq` handles short writes.

## Receive one object

1. In `OnObject`, use `d.Subscription()` to identify the request. Two subscriptions can share a wire alias. The first object binds the subgroup to one subscription, even across a pause.
2. In `OnData`, return the length of the consumed prefix. Copy any bytes and properties you keep beyond their respective callbacks.
3. In `OnEnd`, release the object’s state and discard pending resumes, even on error. Empty objects can end without `OnData`. `OnSubgroupEnd` ends the stream. Live datagrams arrive whole in `OnDatagram`.

For example, if `OnData` offers `ready` and you consume `re`, return `2`. When the sink has room, call `Delivery.Resume()` on the owner. Expect `ady` across one or more callbacks unless the delivery ends first.

Canceling a subscription discards queued resumes and ends active deliveries with `zmoq.ErrCanceled`. This applies even if you cancel in `OnObject` for an empty object or in `OnData` after consuming the final span. A later session close preserves that error. If you close first, `OnEnd` reports `zmoq.ErrClosed`.

For [forwarding](relay.md#forward-objects-yourself), save `d.FirstObject()` in `OnObject`. It identifies the original first object of a live subgroup. The header flag `m.Group.First` stays set on subsequent objects.

## Send one object

Open one stream per group and subgroup ID pair with `Publication.OpenSubgroup`. Use strictly increasing object IDs and a non-nil result callback. `SendObject` copies encoded properties at admission. Set `Group.WithProperties` before opening a stream that carries them.

**If `Send` or `SendObject` returns an error**, you retain the payload. No callback follows.

| Error | Action |
| --- | --- |
| `iox.ErrWouldBlock` | Wait for [`OnCapacity`](#who-retries), then retry the whole object if still relevant. |
| `zmoq.ErrFiltered` | Skip the object. Reassess interest on `OnChange`. |
| `zmoq.ErrState` | Check for an outstanding send, a missing callback, an invalid ID or properties, or an admitted end marker. |
| `zmoq.ErrLimit` | Check the object and property sizes against the limits. |

**If the call returns `nil`**, keep the payload immutable until its single `Result(n, err)`. Count `n` payload bytes even on error. Never resubmit an accepted prefix. After success, send the next object only if the subgroup is still open and you have sent no [end marker](#finish-or-reset). A result error ends the stream.

The count measures local transport handoff. Require an application acknowledgment if peer receipt matters.

For best-effort delivery, `Publication.Datagram` lets you reuse input immediately on return. A datagram has no result callback or automatic retry. An `iox.ErrWouldBlock` here does not schedule `OnCapacity`.

## Who retries?

Wait for the event that can make progress. `OnCapacity` notifications can coalesce and reserve no credit. Drop pending retries when the request or offer ends.

| What stopped | Who continues and when |
| --- | --- |
| `OnData` consumed a prefix | The receiver calls `Delivery.Resume` when its sink has room. |
| A stream send returned `nil` and the transport stalled | `zmoq` resumes the remaining bytes. The caller waits for the result. |
| A request, [offer acceptance](history.md#serve-the-range), `OpenSubgroup`, stream send, `Publication.Notify` or [watch notification](README.md#follow-a-prefix) returned `iox.ErrWouldBlock` | The caller retries the operation on `OnCapacity` if still relevant. |
| `Finish` or `FinishAt` returned `iox.ErrWouldBlock` on an empty subgroup | On `OnCapacity`, retry `FinishAt` with the original FIN time. An empty stream can need a timer slot. |
| A subscription or watch update returned `iox.ErrWouldBlock` | The initiator waits for the previous update to succeed in `OnUpdated` or [`OnWatchUpdate`](README.md#change-or-end-a-watch). |
| `UpdatePosition` returned `iox.ErrWouldBlock` | The publisher calls `Publication.ResumeUpdate` when the position becomes available. |

If permission can change, install [`Handler.Allow`](status.md#keep-revocation-final). When it changes, call `Session.Recheck()` on the owner. Activity on another stream leaves a blocked send asleep. Rechecks can coalesce and deadlines still apply.

## Change a subscription

Use `Subscription.Pause`, `Subscription.Resume` or `Subscription.Update` to change what the peer sends. `Delivery.Resume` only continues a local read.

| Callback | Meaning |
| --- | --- |
| `OnUpdated` | The peer decided your update. On error, wait for `OnDone` to release request state. |
| `OnState` | The publisher sent a notification or its update was accepted. Your pending update still needs a decision. |
| `OnChange` | The publisher sees the committed options. Recheck queued objects with `Publication.Matches`. |

After you accept a `PUBLISH`, the publisher can also request changes. If `Authorize` rejects an update, keep the subscription until `OnDone`. The publisher’s `PUBLISH_DONE` with code 8 (`UPDATE_FAILED`) can arrive before the last subgroup ends. `OnDone` reports that error once delivery drains, or `zmoq.ErrTimeout` if the drain deadline expires.

If the response stream ends without a decision, `OnDone` or `OnWatchEnd` reports `ErrState` unless a more specific error is available. Discard the pending change. A [FETCH data stream](history.md#fetch-a-range) can finish while the response is pending.

### Resolve the position

Only the subscriber can set or remove subscription range filters. `Subscription.LocationFilter()` and `Publication.LocationFilter()` give the committed absolute interval for live delivery. A `Next` or `Relative` start stays fixed as `Largest()` advances. An empty normal object can advance `Largest()`. End-of-group and end-of-track statuses mark excluded locations and leave it unchanged.

By default, updates use the largest location observed on this publication. If filtering hides newer objects, supply `Handler.UpdatePosition(pub, filter)`.

- `pub` still reflects the committed subscription. `filter` is the proposed location filter, or the current absolute interval if unchanged.
- One result determines the reply, any new relative start and the [fill](history.md). For an empty track, return a false presence flag and a nil error.
- While waiting, the old filter applies. `ResumeUpdate` can run `OnFill` and `OnChange` before returning. A nil return admits the retry. Another `iox.ErrWouldBlock` from the lookup keeps the original `Limits.DrainTimeout` deadline. Failure or expiry rejects the update and ends the publication.

### Apply the change

Call `Publication.Notify` to report the current pause state and location filter. Check `Publication.Matches` before queueing each object. A match reserves no capacity. A filter change can interrupt an accepted send with `ErrFiltered` and a nonzero count. Keep the payload until the result.

New timeouts apply to the next object or first observation of FIN, including on open subgroups. An admitted object or observed FIN keeps its deadline. A zero subscriber timeout leaves the publisher’s [delivery limits](relay.md#forward-objects-yourself) in effect.

## Finish or reset

Use `SendStatus` with an empty payload to mark the end of a group (3) or track (4). After admission, further objects on that stream return `zmoq.ErrState`. An empty object with status 0 leaves the stream open.

- **Subgroup.** Queue FIN with `Subgroup.Finish` after admitting the complete subgroup. You can skip a prefix below the subscription start. If a pause or filter omits an object at or beyond that start, call `Reset`. Wait for any outstanding result before reopening the same IDs. On `iox.ErrWouldBlock`, retry `OpenSubgroup` on `OnCapacity`.
- **Publication.** Finish or reset every subgroup before `Publication.Finish`. Use `Abort` to interrupt an accepted publication or `Cancel` to withdraw a pending one.
- **Subscription.** After `Subscription.Cancel`, release each delivery in `OnEnd`. Keep accepted request state until `OnDone`, which can arrive later if the transport still holds an update.
