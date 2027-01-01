# Verify changes to zmoq

For application code, use the [loopback check](../AGENTS.md#verify). For changes to zmoq, run the relevant checks from the module root with Go 1.27+. See the [regression index](#regression-index) for focused tests and [benchmarks](../BENCHMARKS.md) for performance and energy measurements.

## Portable behavior

Exercise wire encoding, session state and relay behavior without a live transport.

```sh
GOWORK=off go test -count=1 ./internal/wire ./internal/core ./relay
```

## Linux bindings and broker

Use [Linux 6.18+ (amd64 or arm64)](../README.md#platform-support) with UDP loopback and `io_uring` enabled. Set `ZMOQ_REQUIRE_URING=1` to fail if the live transport tests cannot run.

```sh
export GOWORK=off ZMOQ_REQUIRE_URING=1
go vet ./...
go test -count=1 -timeout=120s ./...
go test -race -count=1 -timeout=4m ./...
```

Both [bindings](session.md) exercise live objects, datagrams and request handling.

| Test | Behavior |
| --- | --- |
| `TestRequests` | Change priority on a paused subscription, request a fill and resume delivery from `OnUpdated`. |
| `TestActiveTimeout` | Keep an expired object off the stream after an acknowledged update. |
| `TestFillCapacity` | Report the update error before publication closure. |
| `TestFetchRejection` | Deliver a FETCH rejection even if the publisher resets the data stream. |
| `TestFetchReset` | Preserve the peer’s stream reset code in `OnFetchEnd` and `OnDone`. |
| `TestRequiresDatagrams` (native only) | Reject a QUIC peer without DATAGRAM support during setup. |

The [broker tests](../native/relay_linux_test.go) cover discovery, live objects and history in `TestBroker` and duplicate suppression in `TestBrokerReplicas`. [`TestListener`](../cmd/zmoqd/main_linux_test.go) verifies that a retired session frees capacity for the next connection.

## Native interoperability

Test `REQUEST_UPDATE` in both directions through your peer’s high-level API. [MOQT draft 23 §6.4.2.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html#section-6.4.2.1) assigns each update a fresh request ID on the original stream.

In a native QUIC loopback test using `moqt-23`, the peers exchanged live objects in both directions. The client also received a datagram, fetched history, queried track status, followed namespace changes and handled a rejected subscription.

Sending frames directly succeeded for pause, resume and two successive priority changes. Two updates failed through the client’s high-level API. The client could not match a subscription update to its `REQUEST_OK` response and rejected a publication update with a fresh request ID.

## Regression index

The tables pair each behavior with the Go package that exercises it. Pass an exact name to `-run`. For example, these commands check resumption at every accepted prefix, both orders of revocation and completion, and relay retention after a reset.

```sh
GOWORK=off go test -count=1 -run '^TestResumeEveryCut$' ./internal/core
GOWORK=off go test -count=1 -run '^Test(WrittenBeforeRecheck|RecheckBeforeWritten)$' ./internal/core
GOWORK=off go test -count=1 -run '^TestPoolAfterFlaggedReset$' ./relay
```

| Package | Checks |
| --- | --- |
| [`./internal/core`](../internal/core) | [Requests and discovery](#requests-and-discovery) · [Delivery](#live-delivery-and-backpressure) · [History and fills](#history-and-fills) |
| [`./relay`](../relay) | [Relay and forwarding](#relay-and-forwarding) · [Replay and retention](#replay-and-retention) · [History and replicas](#relay-history-and-replicas) |

### Requests and discovery

| Behavior | Tests in `./internal/core` |
| --- | --- |
| [ID reservation on cancellation, reordering and reuse with one slot](README.md#choose-a-request) | `TestCanceledRequestID`, `TestSparseRequestIDs` |
| [SETUP or GOAWAY write failure and connection loss](session.md#session-lifecycle) | `TestControlWriteFailure` |
| [Session closure during authorization or a fill update](session.md#open-a-session) | `TestCloseDuringOfferAuthorization`, `TestCloseDuringFillUpdate` |
| [Shutdown with a pending write or reset](session.md#close) | `TestShutdownDuringSend`, `TestShutdownDuringUpdate`, `TestFillResetAfterClose` |
| [Offer expiry, rejection and late streams](README.md#choose-a-request) | `TestCloseDuringWithdrawal`, `TestDeclinedPublication`, `TestEarlyPublicationCompletion` |
| [Watch filters for live delivery and fills](README.md#follow-a-prefix) | `TestWatchFilterSets` |
| [Prefix changes, stale removals and cancellation](README.md#follow-a-prefix) | `TestPrefixUpdateAndStaleWithdrawal`, `TestCancelDuringPrefixUpdate` |
| [Partial writes, error ordering, deadlines and slot reuse](delivery.md#who-retries) | `TestRequestWait`, `TestUpdateFailureOrder`, `TestRequestDeadlineDuringLoan`, `TestCancelDuringRequestLoan` |
| [Crossed updates and cancellation during a deferred update](delivery.md#change-a-subscription) | `TestUpdateBehindPublishOK`, `TestCancelDuringDeferredUpdate` |
| [Publisher update rejection, late subgroup FIN and drain timeout](delivery.md#change-a-subscription) | `TestRejectedPublisherUpdate` |
| [Missing decisions and explicit rejection](delivery.md#change-a-subscription) | `TestUpdateResponseFIN`, `TestWatchUpdateDecision`, `TestRejectedLiveUpdate`, `TestRejectedFetchUpdate` |
| [Which peer can change range filters](delivery.md#change-a-subscription) | `TestPublisherRangeFilters`, `TestSubscriberRangeFilterOnPublish` |
| [Position lookup, reply credit, timeout and cancellation](delivery.md#resolve-the-position) | `TestUpdatePositionWait` |
| [One incoming update per stream, acceptance and reply credit](delivery.md#change-a-subscription) | `TestIncomingUpdateLimit`, `TestUpdateDuringAcceptance`, `TestIncomingUpdateCredit` |
| [Repeated replies at a maximum-width location](delivery.md#change-a-subscription) | `TestUpdateReplyAllocations` |

### Live delivery and backpressure

| Behavior | Tests in `./internal/core` |
| --- | --- |
| [Object order and paused delivery on a shared alias](README.md#start-live-delivery) | `TestSharedTrackAlias`, `TestReceiveBeforeAliasAndPause` |
| [Cancellation on an empty object, the final span or a queued resume](delivery.md#receive-one-object) | `TestCancelBeforeDeliveryEnd`, `TestCancelBeforeResume` |
| [Late acceptance, cancellation, datagrams and stream counts on shared aliases](delivery.md#receive-one-object) | `TestSharedAliasOwnership`, `TestPublishSharedAlias`, `TestSharedAliasWake`, `TestSharedAliasDrain` |
| [Location bounds, group order and notification retries](delivery.md#apply-the-change) | `TestNotifyLocationFilter`, `TestNotifyCapacity` |
| [Resumption at each accepted prefix](delivery.md#send-one-object) | `TestResumeEveryCut` |
| [Empty objects and end markers before FIN](delivery.md#finish-or-reset) | `TestLiveEndMarker` |
| [Reopening a subgroup after reset when publications share the same IDs](delivery.md#finish-or-reset) | `TestSubgroupKeyOwnership`, `TestPriorityAndCapacity` |
| [Progress on other streams, coalesced rechecks and expiry after slot reuse](delivery.md#who-retries) | `TestSendWait`, `TestRecheckDuringSendTurn`, `TestSendTimerReuse` |
| [Property encoding at the first admission](relay.md#recognize-a-complete-replay) | `TestRelayPropertyReservation` |
| [Accepted bytes when permission changes during a write](status.md#check-the-result) | `TestRevoke`, `TestWrittenBeforeRecheck`, `TestRecheckBeforeWritten` |
| [Datagram permission and closure during a send check](status.md#check-the-result) | `TestDatagramPermission`, `TestCloseDuringSendCheck`, `TestEndDuringDatagramCheck` |
| [Publication aborts during a write, after FIN submission or before a late update](delivery.md#finish-or-reset) | `TestPublicationAbort`, `TestAbortBeforeUpdate` |
| [Deadlines on open subgroups and partially sent objects](delivery.md#apply-the-change) | `TestActiveTimeoutUpdate`, `TestUpdateDuringPartialObject` |
| [FIN timestamps, retries and timer credit](relay.md#forward-objects-yourself) | `TestObservedFIN`, `TestFinishAtZero`, `TestEmptySubgroupTimeout` |
| [Permission checks and accepted payload bytes through FIN](status.md#check-the-result) | `TestFinishDuringSend` |
| [FIN deadlines across revocation, sender reuse and publication abort](delivery.md#finish-or-reset) | `TestFinishDuringRecheck`, `TestRelayFINRetirement` |
| [Timer capacity and retry](delivery.md#who-retries) | `TestSubgroupTimerCapacity`, `TestTimerCapacityAfterPosition`, `TestSubgroupTimerWake` |
| [Original first object when forwarding a suffix](delivery.md#receive-one-object) | `TestFirstObject` |
| [Timeout overrides on an individual datagram](relay.md#forward-objects-yourself) | `TestDatagramTimeoutOverrides` |

### History and fills

| Behavior | Tests in `./internal/core` |
| --- | --- |
| [Late decisions, resets and partially written rejections](history.md#fetch-a-range) | `TestResponseAfterDataFIN`, `TestFetchResetAwaitingUpdate`, `TestFetchRejectionWaitsForCredit` |
| [Live status, omitted largest location and writer bounds](history.md#fetch-a-range) | `TestLiveStatusPosition`, `TestFetchLargest`, `TestFetchWriterLargest` |
| [Fill snapshot during live sends, finish, abort and empty updates](history.md#fill-a-live-subscription) | `TestPublishFillSnapshot`, `TestUpdateFillSnapshot` |
| [Reserving and reusing the last sender](history.md#reserve-a-sender) | `TestPublishFillReservation`, `TestAcceptFillWait` |
| [Partial headers during reset, abort, cancellation and disconnect](history.md#complete-or-reset-the-writer) | `TestFillResetPrefix`, `TestFillResetOnAbort`, `TestFillResetDuringSend` |
| [Rejection before closure, paused fills and deferred updates](history.md#fill-a-live-subscription) | `TestFillUpdateCapacity`, `TestPausedFillUpdate`, `TestFinishWithDeferredUpdate` |
| [Inherited filters, explicit defaults, group order and combined limits](history.md#serve-the-range) | `TestUpdateFillInheritance`, `TestFillTrackOrder`, `TestFillFilterOverrides`, `TestFillRangeLimit` |
| [Split header deadlines and prefix release before fill reset](relay.md#forward-objects-yourself) | `TestSplitHeaderDeadlines`, `TestExpiredFillPrefix` |

### Relay and forwarding

| Behavior | Tests in `./relay` |
| --- | --- |
| [Overlapping watches, direct requests and filter removal](README.md#follow-a-prefix) | `TestWatchSessionRoles`, `TestTrackFilterAtCapacity` |
| [Committed skips and blocked retries after a role or permission change](relay.md#follow-tracks-on-a-paused-source) | `TestSkippedPublication`, `TestSkippedPublicationWaitsForCapacity` |
| [Source selection, capacity and demand after a pause](relay.md#follow-tracks-on-a-paused-source) | `TestPausedTrackSelection`, `TestPausedTrackAtCapacity`, `TestWatchDuringPause` |
| [Concurrent interest before downstream acceptance](relay.md#follow-tracks-on-a-paused-source) | `TestSharedTrackWatchAdmission`, `TestRecheckBeforeDownstreamAcceptance` |
| [Namespace bursts, permission changes, replacements and name limits](relay.md#keep-namespace-discovery-current) | `TestNamespaceCapacity`, `TestNamespaceRefreshWhileBlocked`, `TestNamespaceReplacementWhileBlocked`, `TestNamespaceLimit` |
| [Source resumption before downstream admission](relay.md#match-upstream-work-to-demand) | `TestPublisherPauseUpdate` |
| [Filtered live and fill bounds after a shared resume](relay.md#resolve-a-starting-position) | `TestFilteredUpdatePosition`, `TestUpdateWaitsForResume` |
| [Replica coverage, wider filters and delayed status replies](relay.md#resolve-a-starting-position) | `TestReplicaPosition`, `TestReplicaFillPosition`, `TestBoundedReplicaAdmission`, `TestDelayedStatusPosition` |
| [Duplicate group requests before and after the first group](relay.md#resolve-a-starting-position) | `TestNewGroupCoalescing` |
| [Frame release while blocked and unsolicited history before live delivery](relay.md#bound-retention) | `TestExpireWhileWaitingForBytes`, `TestPublisherFillBeforeLive` |
| [Two-object pool, shared prefixes and outstanding writes](relay.md#change-a-filter-during-a-write) | `TestRelayFilterPressure`, `TestFilterKeepsSharedPrefix`, `TestFilterDuringBorrow` |
| [Filtering before the first write or across a gap](relay.md#change-a-filter-during-a-write) | `TestFilterBeforeFirstWrite`, `TestFilteredGapResetsSubgroup` |
| [First-object overrides and FIN deadlines after receiver reuse](relay.md#forward-objects-yourself) | `TestFilteredSubgroupTimeouts`, `TestFilteredTimeoutAfterCapacity` |
| [Replacement during a write, queued successors and subscriber departure](relay.md#change-a-filter-during-a-write) | `TestReplacementDuringLoan`, `TestFilterInterruptsHead`, `TestSharedReserveAfterDeparture` |

### Replay and retention

| Behavior | Tests in `./relay` |
| --- | --- |
| [Overlapping streams, changed properties and empty resets](relay.md#recognize-a-complete-replay) | `TestOverlappingSubgroup`, `TestEmptySubgroupReset` |
| [Complete copies, missing suffixes and delayed resets with a full pool](relay.md#recognize-a-complete-replay) | `TestSubgroupReplay`, `TestSubgroupReplayDrain` |
| [Older readers, repeated starts and gaps between selected objects](relay.md#recognize-a-complete-replay) | `TestOverlappingSubgroupTail`, `TestDuplicateSubgroupHead`, `TestEffectiveReplayHeader`, `TestFilteredReplayGap` |
| [Sparse IDs and a changed start during a write](relay.md#recognize-a-complete-replay) | `TestQueuedSubgroupHandoff`, `TestQueuedHandoffAfterUpdate` |
| [Late predecessors, disjoint filters and a shared pool](relay.md#bound-retention) | `TestQueuedPredecessor`, `TestFilteredGroupPreservesReplay`, `TestSharedPoolReplay` |
| [Outstanding writes and overload on another track](relay.md#bound-retention) | `TestSharedPoolOverload` |
| [Replacements needed for properties or a clean group end under FETCH pressure](relay.md#decide-whether-to-finish) | `TestPoolPreservesRequiredReplay`, `TestPoolAfterFlaggedReset`, `TestPartialReplayAfterFilter` |
| [Replaying objects after a filter change or a move past the old start](relay.md#decide-whether-to-finish) | `TestRepeatedHeaderAfterFilter`, `TestFilteredReplayPrefix`, `TestFilteredReplayAfterAdvance` |
| [Promoted starts, shorter replays and confirmation of a queued tail](relay.md#recognize-a-complete-replay) | `TestPromotedSubgroupHead`, `TestReplayDuringQueuedHandoff`, `TestReplayConfirmsQueuedTail` |
| [Properties, stream order and conflicting group-end flags](relay.md#recognize-a-complete-replay) | `TestReplayWithProperties`, `TestPlainReplayAfterGroupEnd`, `TestOverlappingReplays`, `TestReplayBeyondQueue`, `TestSubgroupEndFlag` |
| [Withdrawn, queued and reserved group-end flags](relay.md#decide-whether-to-finish) | `TestReplayAfterFlaggedReset`, `TestQueuedReplayEndFlag`, `TestPartialReplayEndFlag` |
| [Queue and pool pressure after narrowing the requested range](relay.md#recognize-a-complete-replay) | `TestReplayHeaderAtCapacity`, `TestNarrowQueuedReplay`, `TestNarrowPastBlockedHead` |
| [Completed copies, delayed confirmation and independent write positions](relay.md#recognize-a-complete-replay) | `TestCompleteReplayAtCapacity`, `TestReplayPressureWithPendingTail`, `TestReplayWithSharedFrames` |
| [Changed start, later properties and restored predecessors](relay.md#recognize-a-complete-replay) | `TestNarrowReplayHeader`, `TestNarrowPartialReplay`, `TestNarrowReplayAtCapacity`, `TestRestoreStartAfterEmptyQueue` |
| [Skipping objects before the first write or after the queue drains](relay.md#decide-whether-to-finish) | `TestSkippedPrefixBeforeReplay`, `TestSkippedObjectAfterDrain` |
| [Restoring a prefix before the first write, including properties on queued objects](relay.md#recognize-a-complete-replay) | `TestReplayBeforeFirstWrite` |
| [Properties on a later object before the first write or during a split payload](relay.md#recognize-a-complete-replay) | `TestPropertiesBeforeFirstWrite`, `TestPropertiesDuringPayload` |
| [Dropping queued objects and replaying a gap before the next write](relay.md#decide-whether-to-finish) | `TestTrimAfterWrite`, `TestTrimBeforeGapAdmission`, `TestReplayBeforeQueuedSuffix`, `TestReplayBeforeWriterReset` |
| [Restoring a start across groups and confirming a group end after the first FIN](relay.md#decide-whether-to-finish) | `TestRestoreGroupStart`, `TestPoolAfterGroupEndConfirmation` |
| [Delayed properties, retained tails and a blocked FIN](relay.md#decide-whether-to-finish) | `TestDelayedPropertyReplay`, `TestReplayBudget`, `TestPendingSubgroupFIN` |
| [Replay with two frames, updated starts, late subscribers and property order](relay.md#recognize-a-complete-replay) | `TestRequestedSubgroupReplay`, `TestRequestedReplayAfterUpdate`, `TestRequestedReplayForLateSubscriber`, `TestRequestedReplayWithProperties` |
| [Conflicting final IDs, later resets and blocked writes](relay.md#decide-whether-to-finish) | `TestOverlappingSubgroupDeadline`, `TestSubgroupFinalObject`, `TestResetAfterSubgroupFIN` |
| [Missing tails, duplicate predecessors and timeout changes before FIN](relay.md#decide-whether-to-finish) | `TestSubscriberCompletion`, `TestDuplicatePredecessor`, `TestLateSubscriberPrefix`, `TestQueuedFINTimeout` |

### Relay history and replicas

| Behavior | Tests in `./relay` |
| --- | --- |
| [Immediate bounds, source selection, short replies and gap order](relay.md#forward-history-requests) | `TestImmediateFetchBounds`, `TestHistoryChoosesCurrentSource`, `TestShortHistory` |
| [FETCH after a live end and allocations on repeated position checks](relay.md#forward-history-requests) | `TestFetchAfterLiveEnd`, `TestFillPositionAllocations` |
| [Arrival order, live exclusions and reported positions](relay.md#interpret-gaps-and-ends) | `TestLiveExclusions`, `TestDelayedLiveEnd`, `TestFetchReportedEnd` |
| [Replica gaps and preservation of the live duplicate window](relay.md#share-a-track-across-publishers) | `TestFetchReplicaEvidence`, `TestFetchPreservesLiveWindow` |
| [Descending ranges, filtered gaps and malformed tracks](relay.md#interpret-gaps-and-ends) | `TestFetchBoundaries`, `TestFetchEvidence`, `TestMalformedFetch` |
| [Subgroup ends before and after FETCH, including eviction](relay.md#interpret-gaps-and-ends) | `TestRecentSubgroupEnds`, `TestFetchSubgroupEnd` |
| [Earlier groups and live arrivals during a blocked history write](relay.md#interpret-gaps-and-ends) | `TestRetainedLivePositions`, `TestHistoryAtHandoff` |
| [Track identity, refusal and group ends before live acceptance](relay.md#interpret-gaps-and-ends) | `TestFetchBeforeSubscription`, `TestFetchEndDuringSubscribe` |
| [Later delivery after a FETCH end, blocked markers and boundary retention](relay.md#interpret-gaps-and-ends) | `TestFetchEndBeforeLive`, `TestFetchEndBeforeHistory`, `TestFetchEndAdmission`, `TestFetchEndRetention`, `TestFinalObjectEvidence` |
| [Source changes during a write, narrow ranges and omitted properties](relay.md#share-a-track-across-publishers) | `TestReplicaContinuity`, `TestNarrowSubgroupRange`, `TestWatchForwardingLimit` |
| [Recovery after reset and replay for a late subscriber](relay.md#share-a-track-across-publishers) | `TestReplicaRecovery`, `TestReplicaSubscriberCoverage` |
