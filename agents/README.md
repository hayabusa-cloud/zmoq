# Build with zmoq

The [loopback example](../README.md#run-locally) follows one update on `demo/status` from publisher to subscriber. In your application, [open a session](session.md) and use its handles on a single [`urex` owner](../AGENTS.md#ownership).

| Task | Guide |
| --- | --- |
| Publish, subscribe, or inspect a track | [Request decisions](#choose-a-request) |
| Discover namespaces or tracks | [Prefix watches](#follow-a-prefix) |
| Handle a short read or a blocked send | [Delivery and retries](delivery.md#who-retries) |
| Retrieve earlier objects | [Standalone FETCH and live fills](history.md) |
| Revoke permission during a send | [A guarded update on `demo/status`](status.md) |
| Serve multiple subscribers | [Relay, retention, and forwarding](relay.md) |

## Choose a request

A track pairs a namespace tuple with a name. For example, the loopback peers identify `demo/status` as `zmoq.Track{Namespace: []string{"demo"}, Name: "status"}`.

Either peer can start a request in [`OnReady`](session.md#session-lifecycle). A `nil` error reserves the request locally. The decision callback reports whether the peer accepted it.

| Intent | Session call | Peer callback and response | Decision callback |
| --- | --- | --- | --- |
| Follow live objects | `Subscribe` or `SubscribeWith` | `OnSubscribe` → `Accept`, `AcceptAt` or `AcceptInfo` | `OnSubscribed` |
| Offer a track | `Publish` | `OnPublish` → `AcceptPublish` | `OnPublished` |
| [Read history](history.md) | `Fetch` | `OnFetch` → `AcceptFetch` | `OnSubscribed` |
| Inspect metadata once | `TrackStatus` | `OnStatus` → `Respond` | `OnTrackStatus` |
| Advertise a namespace | `PublishNamespace` | `OnWatch` → `AcceptWatch` | `OnWatching` |
| Discover namespaces or tracks | `SubscribeNamespace` or `SubscribeTracks` | `OnWatch` → `AcceptWatch` | `OnWatching` |

As the initiator, keep the handle for cancellation. Requests on different streams can arrive out of order. Use `id, ok := handle.ID()` to correlate events within the session when `ok` is true. A reported ID stays reserved even if you cancel before the first write.

As the responder, check the result of the acceptance call or `Offer.Reject`. To [defer a decision](status.md#wait-for-a-local-decision), retain the offer on the owner. `Offer.Wait(ms)` can shorten the deadline. Zero leaves it unchanged. Discard pending work on `OnWithdraw`.

When a retained offer expires, `OnWithdraw` receives `zmoq.ErrTimeout`. Closing the session in that callback discards the queued rejection. If the session stays open, the request slot is released once the rejection is sent.

In `OnPublish`, an early `PUBLISH_DONE` leaves the offer deadline unchanged. After `AcceptPublish`, `zmoq` waits for late streams. Rejecting the offer releases the slot after the reply, even if those streams never arrive.

## Start live delivery

The first send depends on which peer initiated the request.

- With `Subscribe`, the publisher can send after accepting the request. If the subscriber requested [history](history.md#serve-the-range), `OnFill` can run inside `AcceptAt` or `AcceptInfo`.
- With `Publish`, the subscriber calls `AcceptPublish`. The publisher waits for `OnPublished` to report success.

If the peer declines, release pending state in the decision callback. After acceptance, the subscriber handles [objects](delivery.md#receive-one-object) until `OnDone`. The publisher releases its state in `OnUnsubscribe`.

## Follow a prefix

To discover what a peer offers under a namespace prefix, start a watch for namespaces or individual tracks.

| Watch | Responder | Initiator |
| --- | --- | --- |
| `SubscribeNamespace` | Pass full namespaces to `Watch.Announce` or `Watch.Remove`. | Handle `OnNamespace`. |
| `SubscribeTracks` | Call `Watch.Publish` for each match. | In `OnPublish`, use `Offer.Parent()` to identify the watch. |

Before offering a track, use `Watch.Matches(track, info)` to check the current prefix and filters without reserving a slot. If the track matches but capacity prevents an offer, call `Watch.Skip`. The initiator receives `OnSkipped`.

Keep that publication skipped for the lifetime of the watch, even if the prefix changes. A new publication or a previously filtered track can still qualify.

If `Announce`, `Remove`, or `Skip` returns `iox.ErrWouldBlock`, wait for `OnCapacity`. Recheck the prefix, filters, permissions, and publishers before retrying. The [relay](relay.md#keep-namespace-discovery-current) handles these retries.

### Change or end a watch

The initiator calls `SetPrefix` to request a change. The old prefix applies until acceptance. `OnNamespace` reports removals before `OnWatchUpdate` reports the new prefix. Canceling during a removal stops further notifications. Rejection ends the watch through `OnWatchEnd`.

The initiator can end a watch with `Cancel` and the responder with `Finish`. In `OnWatchEnd`, discard retries and release watch state. Existing publications continue independently.

---

[Contributor checks](verification.md) · [Benchmarks and energy measurement](../BENCHMARKS.md)
