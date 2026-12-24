# Share a relay

The [sample broker](../README.md#run-a-relay) puts all admitted clients in one trusted namespace. Outside loopback it requires `-client-ca` for client certificate verification.

To embed a [relay](../relay), set `opts.Authorize` for downstream access and call `r, err := relay.New(opts)`. A missing check returns `zmoq.ErrDenied`. Set `opts.AuthorizePublish` to admit dynamic publishers. Share `r` only among sessions on the same owner.

## Choose the handlers

| Topology | Handlers |
| --- | --- |
| Peers can publish and subscribe | Install `r.Handler()` on each session. |
| One fixed source | Use `r.Upstream()` on the source session and `r.Downstream()` on consumer sessions. |

When [wrapping a handler](../cmd/zmoqd/main_linux.go), preserve `OnCapacity` for retries, `Allow` for permission checks and `UpdatePosition` for [subscription updates](delivery.md#change-a-subscription). If a grant changes, call `Session.Recheck()` on the affected session’s owner.

### Match upstream work to demand

The relay shares one upstream subscription per publisher and track. It allows one outstanding update per source and combines later changes into the next update.

- To stop live traffic you no longer need, use [`Subscription.Pause`](delivery.md#change-a-subscription). A short `OnData` count only pauses a local stream.
- The relay requests an upstream pause once all accepted consumers are paused and no admission, position lookup or refresh is pending. When the last consumer leaves and no refresh is pending, it cancels a subscription it initiated.

## Keep namespace discovery current

Size `zmoq.Limits.Requests` for the distinct names a [namespace watch](README.md#follow-a-prefix) must hold. Exceeding that limit ends the watch.

If the response queue fills, the relay waits for `OnCapacity` and rechecks the prefix and permissions. A name that disappears before admission needs no withdrawal.

For example, two publishers advertising `demo/live` produce one announcement. The relay withdraws the name when the last publisher leaves. A replacement arriving before the withdrawal enters the queue keeps the name visible.

## Follow tracks on a paused source

The relay checks each track watch’s filters before waking a paused publisher.

| Watch state | Result |
| --- | --- |
| Track excluded | No offer or skip. A later filter change can admit the track. |
| Match with a free consumer slot | The offer waits for the source’s latest position. A paused subscriber can share the track with a live one. |
| Match at capacity | The watcher receives `PUBLISH_SKIPPED` without waking the publisher. |

Several watches on one session can each receive an offer. If a skip waits for capacity and that session publishes or directly requests the track, the relay drops the pending skip. Canceling a watch leaves existing subscriptions intact.

## Resolve a starting position

The relay selects the largest location among established, unpaused sources covering the requested interval. A source delivering from group 3 can serve a request starting at group 5 while a request starting at group 2 waits for wider coverage.

- **Live delivery.** Switching to `Next` when the largest object is in group 10 excludes a late group 5. A [fill](history.md#fill-a-live-subscription) with `Filter.Mode` set to `All` can retrieve history through the advertised object.
- **Track status.** When a forwarded query returns, a newly resumed source can supply a newer position. The reply keeps the publisher’s properties and expiration.
- **Dynamic groups.** If `Subscription.DynamicGroups()` is true, request a fresh group with `NewGroup: new(uint64(0))`. The relay combines duplicates until the largest group advances. The first group on an empty track counts.

## Bound retention

Size the shared pool separately from the backlog per consumer. The defaults reserve 2 MiB for object data, excluding metadata.

| `relay.Options` | Default | Budget |
| --- | --- | --- |
| `Consumers` | 64 | Pending and accepted live consumers. History transfers have a separate limit of the same size. |
| `Objects` | 32 | Shared pool for all live tracks and history transfers. |
| `ObjectBytes` | 64 KiB | Payload and encoded properties combined, per object. |
| `Queue` | 8 | Backlog beyond one current live object. All subgroups of one consumer share `min(Objects, Queue + 1)` slots. Each FETCH has its own queue. |

With `Publishers` set to 1 (the default), the relay skips the payload copy when no subscriber needs a live object. Under pressure it reclaims redundant copies before dropping a slow consumer. Other tracks and FETCH requests cannot reclaim outstanding writes or replacements required for clean completion. This protection starts as soon as the relay knows a pending object requires properties, even before the payload is complete. Only the requesting live track can lose a slow consumer. A FETCH can fail independently.

### Change a filter during a write

Excluded objects take no queue slots. A filter change releases excluded entries and partial input nobody else needs. An accepted [payload](delivery.md#send-one-object) stays borrowed until its result. If the change interrupts a send, the relay keeps matching successors. A replacement on the same subgroup waits for the result. Other subgroups can proceed.

### Recognize a complete replay

Replacement data can precede the old stream’s reset. Each subscriber needs a continuous sequence from its own start. Either stream can establish the order, even when the relay skips a duplicate payload.

For example, suppose a subgroup contains objects 2, 4, 6 and 8.

| Observation | Consequence |
| --- | --- |
| The subscriber starts at 3 | It needs 4, 6 and 8. Object 4 travels without `FIRST_OBJECT` because the subgroup started at 2. |
| The writer holds 4 and two streams start at 6 | One copy of 6 suffices. Repeating 6 alone leaves its predecessor unknown. Seeing 4 followed by 6 confirms the transition. Otherwise the writer must reset before sending 6 on another stream. |
| 8 waits for the first write when the start moves back to 4 | A replay of 4 and 6 can precede the queued 8 if the original stream established that 8 follows 6. The new header also preserves support for properties on 8. |
| 8 is queued behind 4 when 6 arrives | The relay can insert 6 before 8. A copy carrying 4, 6 and 8 in order confirms both transitions. |
| The start advances to 5 before or during a replay of 4 and 6 | Seeing 4 followed by 6 lets the replacement start at 6. The relay keeps 6 while the replay catches up. Restoring the start to 4 before closure requires 4 again. |

A repeated start with the same effective header needs no new slot for a contiguous range. Object ID or property filters can leave gaps, so the relay preserves a replacement when necessary. A shorter replay cannot displace a complete copy. Either reader can extend a matching prefix. A reset of one reader preserves that prefix while another remains active.

The first accepted object fixes the stream’s property encoding. If the relay has already read properties on a later object, it can send the earlier objects with empty property lists while the later payload arrives. Once a plain stream has started, a replay with `WithProperties` can take over when it catches up. Alternate headers use spare capacity until needed.

If a replay replaces a writer’s unconfirmed group-end flag, the replacement keeps the writer’s support for properties. It can encode an empty property list for each object from a plain stream and still forward properties on a later object from another stream.

### Decide whether to finish

When a filter removes every queued object, an active writer still counts the objects it has already sent. The start in effect at closure determines which objects the subscriber still needs. While the next object waits for byte credit, the relay keeps the writer open so a replay can fill a gap. A replica can supply an object the subscriber missed even if the relay has seen it before.

For example, a subscriber receives 4 and advances its start to 8 while 6 waits for credit. The relay drops 6. A start of 7 still lets the writer send 8 and finish cleanly. If the subscriber moves the start back to 6 while 8 is queued, the relay can insert a replay of 6 before 8. Repeating 8 alone leaves 6 missing and requires a reset.

- The first clean FIN on a nonempty stream fixes the final object ID. A missing object at or beyond the subscriber’s current start requires a reset. A complete copy keeps the subgroup reserved until the downstream FIN completes.
- Before reserving a header, the relay can omit a disputed group-end flag. If every reader that declared group end resets, queued objects can continue without the flag. Once a writer declares group end, clean completion requires a clean upstream FIN carrying that flag.
- A filter change can keep an object in range while suppressing the group-end flag on a replacement stream. Even identical upstream headers can then produce different downstream headers. If the writer already committed the flag, a replacement can take over once it catches up through the last selected object.
- A shorter replay uses spare capacity. Other requests cannot displace a complete replacement needed for a clean FIN. When only one object needs replaying, protection starts while its payload is arriving.
- The first upstream FIN fixes the subscriber’s timeout, including zero. The deadline runs while waiting for another reader, a sender slot or byte credit. Later updates apply to subgroups still awaiting FIN.

## Share a track across publishers

Set `Publishers` above 1 for replicas. The first publisher sets the forwarding limit. A replica with a shorter limit cannot join. `OmitProperties` suppresses properties in the response while the limit remains in effect.

The relay compares fingerprints for the last `Objects` live locations per track. Copies must agree on delivery mode, subgroup, priority, status, payload and encoded Immutable Properties. Mutable properties can differ. Comparison needs the payload, but the window retains no borrowed bytes. Older duplicates can pass.

- **Streams.** Progress is per subscriber. If a publisher resets after object 0, a replica can restore 0 before sending 1. A subscriber that already has 0 can continue at 1. The relay remembers delivery for the last `Objects` completed subgroups per track.
- **Datagrams.** Matching live copies are suppressed within the window.
- **History.** A matching copy requested by FETCH is delivered and leaves the live window unchanged.

## Forward history requests

For [history](history.md), the relay issues one upstream FETCH, preferring the eligible publisher with the latest known position. A standalone FETCH uses the latest eligible position when the reply arrives. A fill keeps the end agreed on by the live subscription.

| Condition | Relay behavior |
| --- | --- |
| `Immediate` | Skip the upstream request. Mark unavailable history through the resolved end `TimedOut`. |
| Publisher stops short | Mark the uncovered range `Unknown` in the requested group order. Source objects and markers must stay within its reported end. |
| No sender for the initial fill | Reject the downstream subscription with request error 9. |
| History imposes a shorter forwarding limit | Mark the fill range `Unknown` and keep live delivery open. |
| Incoming publication includes an unsolicited fill | Discard it before reserving a frame. The same object can still arrive live. |

### Interpret gaps and ends

An unmarked gap means nonexistence unless range filters apply, in which case it means `Unknown`. At the reply, the relay records known source positions and retained normal objects. Before forwarding a gap or boundary it rechecks live observations, including subscriptions opened during FETCH. A newly observed object can contradict a queued gap without changing the agreed range.

For example, a retained object 6 in group 3 rules out a `Missing` range covering it or a group end at object 1, even after the publisher reaches group 4. In descending order, a newer object already forwarded rules out an end of track in an older group.

| Evidence | Boundary |
| --- | --- |
| Live end status | Excludes its own location. |
| Datagram with the end flag | Includes that datagram as the final object. |
| Subgroup FIN | All clean copies must agree on the final ID. Only a flagged clean FIN establishes a group end. A later object in a different subgroup or a datagram can follow an unflagged FIN. |
| FETCH marker | Takes effect when the writer admits it. After object 6 followed by `EndGroup`, another request can return 6, but a live object 7 in that group contradicts the end. |

Per live track, the relay retains the track end, active subgroups and up to `Objects` recent ends each for groups and subgroups. A contradiction or `MALFORMED_TRACK` ends live subscriptions, rejects pending FETCH requests and resets active history streams on that track. Other tracks on the session remain usable.

## Forward objects yourself

Save the `Object` value in `OnObject` and copy borrowed `Properties` if you queue it. It carries the first object’s timeout settings even if a filter excludes that object. Set `Group.First` from [`Delivery.FirstObject()`](delivery.md#receive-one-object) for the first object you forward.

Record the time on entry to `OnObject`. For a split header, `d.Subscription().HeaderStart()` gives the first fragment’s time. Preserve both across retries.

| Limit | Starts at | Action |
| --- | --- | --- |
| `Info.MaxCacheDuration()` | First header byte | Start forwarding in time. A present zero forbids a later start. An accepted stream prefix alone leaves the deadline active. |
| `ObjectTimeout` | Last header byte | Hand off the entire object in time. |
| `SubgroupTimeout` | First upstream FIN | Call `ObserveFIN` as soon as you have both the FIN time and an admitted send. Pass the same time to `FinishAt` after the last admission. Both calls reject a zero time with `zmoq.ErrState`. |

- **Live stream.** Use `Subgroup.ForwardFrom` with both times. If `HeaderStart()` is zero, use `Subgroup.Forward` with the completion time. Keep the payload until its [result](delivery.md#send-one-object), even after a timeout.
- **History.** Pass the first fragment time to `FetchWriter.Forward` or `ForwardMarker`. If `HeaderStart()` is zero, use the callback time.
- **Datagrams.** Pass the arrival time to `Publication.ForwardDatagram`. On `ErrTimeout`, drop the datagram and continue.
