# Measure zmoq

Use the CPU benchmarks to compare session, wire and relay work. Measure [device energy](#measure-device-energy) separately under a representative playback workload.

## Compare revisions

Use the same Go build, processor, CPU affinity, power mode and background load for both revisions. Record `go version`, `go list -m all`, `git rev-parse HEAD`, `uname -srmo` and the CPU model. Alternate the order of the two revisions on an otherwise quiet machine.

From each module root, collect ten samples per workload.

```sh
export GOWORK=off
go test -run='^$' -bench=. -benchmem -cpu=1 -count=10 -benchtime=200ms -timeout=120s ./internal/core ./internal/wire ./relay
```

Keep the raw samples. Compare distributions of time per operation, bytes allocated and allocations per operation. To vary a payload or the write allowance, change both revisions of the [send workload](internal/core/benchmark_test.go) identically and keep the session budget above the payload size.

## Session progress

| Workload | What one iteration measures |
| --- | --- |
| `Send/direct` | Submit a 48-byte object on an open subgroup and accept its header and payload. |
| `Send/short` | Repeat with a 24-byte encoded allowance, one writable wake and a suffix retry. |
| `SendWithWaits` | Send 48 bytes while 63 sibling streams lack write credit. The `blocked-checks/op` metric counts permission checks on those siblings during each successful send. |
| `Subgroup/0`, `Subgroup/4`, `Subgroup/63` | Open a subgroup, send one 48-byte object and finish the stream. The suffix counts sibling subgroups already reserved in a pool of 64 slots. |
| `Idle` | Visit an established session with no outstanding work. |
| `IdleWithBlockedRequests` | Visit a session with 64 subscription requests waiting for writable streams. No credit or deadline arrives during the measured turns. |

The idle cases measure one visit to the session. Use device measurements to determine how often the runtime wakes during idle periods.

## Wire encoding and parsing

| Workload | What one iteration measures |
| --- | --- |
| `FetchRecord` | Encode and decode one 1,200-byte object header in an established fetch stream, reusing its group and priority. |
| `Frame` | Locate a complete SUBSCRIBE body in a prepared buffer. |
| `Object` | Encode and decode the stream header fields for one 1,200-byte object. |

## Relay forwarding

| Workload | What one iteration measures |
| --- | --- |
| `Relay/single` | Forward a 1,200-byte live object from one publisher to one subscriber on an open subgroup. |
| `Relay/replicated` | Receive the same object from two publishers and forward one copy using the default duplicate window. |
| `RelayFiltered/1200`, `RelayFiltered/65536` | Consume a live object below the only subscriber’s start location. The suffix gives the input payload size in bytes. |

The [single and replicated workloads](relay/benchmark_test.go) count bytes delivered to the subscriber. Both include parsing, the bounded payload copy, queueing and local transport handoff. The replicated case also reads the second copy and compares object identities. `RelayFiltered` counts input bytes consumed without downstream delivery.

## Measure device energy

These CPU workloads exclude TLS, sockets, packet loss and radio activity. Run the [live transport tests](agents/verification.md#linux-bindings-and-broker) separately with `ZMOQ_REQUIRE_URING=1`.

For a power comparison, use the same physical device and hold content, delivered quality, network conditions and latency targets constant. Measure startup, idle and steady playback separately. Record energy per minute, wakeups, radio activity, late objects and stalls together.
