# Combine history and live delivery

Use a standalone FETCH for a finite range or a fill to keep receiving live objects. Both use the [object callbacks](delivery.md#receive-one-object).

| Goal | Request | Completion |
| --- | --- | --- |
| Read a finite range | [`Session.Fetch`](../README.md#retrieve-earlier-objects) | `OnFetchEnd` ends the data stream. `OnDone` ends the accepted request. |
| Add history to live delivery | `Options.Fill` on `SubscribeWith` or `Publish`, or `Update.Fill` on `Subscription.Update` | Each fill has its own `OnFetchEnd`. Live delivery can continue. |

## Fetch a range

`Session.Fetch` returns a subscription handle. `Between` includes both endpoints. `Relative` and `Next` require a live subscription.

- **Early data.** Objects can arrive before `OnSubscribed`. Keep them provisional until the peer accepts and each object reaches a successful `OnEnd`. Discard them on refusal.
- **Position.** `Subscription.Largest()` reports the position announced by the publisher. The publisher can omit it if the requested range ends earlier. The presence flag can stay false even after objects arrive. Track delivery through `OnObject` and `OnEnd`.
- **Reset.** Both bindings report a peer stream reset as `*zmoq.Error` with `Scope == "stream"`. A stop of the send direction has scope `"stop"`. Check the scope before interpreting `Code`.

The request decision or a [priority update](delivery.md#change-a-subscription) can outlive the data stream. After a reset, `OnUpdated` can still settle the update. Rejection supplies the request error. Acceptance preserves the data error.

## Fill a live subscription

A fill ends at the largest location advertised in `SUBSCRIBE_OK`, `PUBLISH` or `REQUEST_UPDATE_OK`, or earlier if its filter narrows the range. A paused subscription, missing largest location or empty range opens no fill stream.

For example, if `PUBLISH` advertises group 7, object 4, sending group 8 in `OnPublished` leaves the fill bound at 7/4. `Publication.Finish` drains the fill. `Publication.Abort` cancels it.

- Route history by `Object.Fetch` and `Object.RequestID`. Handle gaps in `OnMarker`. Locations marked `TimedOut` or `Unknown` may be retrievable later.
- To suppress duplicates, keep a bounded set keyed by track, group ID and object ID. A lower group can still contain new objects.

## Bound the wait

| Scope | Setting |
| --- | --- |
| Local request lifetime | `Subscription.SetDeadline`. A zero time clears it. Expiry reaches `OnSubscribed` before acceptance or `OnDone` afterward. |
| Relay wait for history | `Options.FillTimeout` for FETCH or `Fill.Timeout` for a fill, in milliseconds. For no wait, set `Immediate` and leave the timeout at zero. |

## Serve the range

In `OnFetch`, pass the actual largest location in `Info` to `Offer.AcceptFetch`. For a live offer, `Accept` advertises no history. Prepare for `OnFill` before calling `AcceptAt`, `AcceptInfo` or [`Publication.ResumeUpdate`](delivery.md#resolve-the-position). Each can invoke it before returning.

If `AcceptFetch`, `AcceptAt` or `AcceptInfo` returns `iox.ErrWouldBlock`, retry the same offer on `OnCapacity` unless it expired or was withdrawn.

Use the resolved settings in `OnFill`. For example, a fill that overrides the priority filter still inherits the subscription’s object ID filter. `FetchWriter.Largest()` preserves the position at reservation, even as live delivery advances. A fill through group 3 can have a snapshot in group 4.

### Reserve a sender

Each nonempty fill reserves a `Limits.Subgroups` slot. An outgoing `Publish` holds it through `OnPublished`. With one slot, a live `OpenSubgroup` in that callback returns `iox.ErrWouldBlock`. Retry on `OnCapacity` after the fill releases the slot.

If an update’s fill cannot reserve a sender, the entire update fails. The subscriber receives request error 9 (`EXCESSIVE_LOAD`) in `OnUpdated`, then publication error 8 (`UPDATE_FAILED`) in `OnDone`.

### Complete or reset the writer

Serialize `FetchWriter.Send` and `Mark` using the [stream retry rules](delivery.md#who-retries). Use `Gap` for a known remaining range. `ErrFiltered` means nothing remains to mark. Call `Finish` after the last admission and release writer state in `OnFetchClosed`.

Use `FetchWriter.Reset` to abandon only the fill. Keep admitted payloads immutable until their results arrive. While the subscription stays open, `zmoq` submits the remaining `FETCH_HEADER` bytes before resetting the stream, even if the publication is then aborted. Closing the session in the payload result stops further writes.

Native QUIC requests reliable delivery of the header prefix. WebTransport protects only its own stream association, so the peer may miss the fill ID.
