# Changelog

All notable changes to this module are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.9.0] - 2026-12-14

### Fixed
- Queue-group subscriptions (`SubscriberOptions.QueueGroup != ""`) now recover
  from server-side permission rejections: `probeConn` probes without joining
  the queue group (so it never steals messages) and matches the resulting
  non-queue permission error instead of requiring the subscriber's queue name
  on the probe response.
- Consecutive subscription-rejection backoff counters now reset once a live
  message is delivered on the connection (without adding locking to the
  delivery hot path), and server-rejection retries no longer emit a false
  `subscribe retried after failed resume` log line before the server answers.
- A mirrored `Subscriber.Stats()` snapshot with some endpoints connected and
  some disconnected no longer reports `Status: "CONNECTED"` alongside
  `Connected: false`; `Status` reflects the first disconnected endpoint while
  `Server` and `Cluster` continue to report the active endpoint.
- Static `nats.go` sentinel errors (`ErrReconnectBufExceeded`, `ErrMaxPayload`,
  `ErrConnectionClosed`, ...) return immediately from `redactError` with zero
  allocations and without short username fragments mangling fixed error text.

### Added
- `ProbeEach(urls ...string) error`: non-panicking multi-endpoint startup probe
  paired with `MustProbeEach`.
- `Subscriber.EndpointStats() []Stats`: per-endpoint statistics snapshots for
  attributing degradation on mirrored subscribers (matching `natslink-rs`).
- `PublisherPool.QueueDropped() uint64`: endpoint send-queue discards summed
  once per endpoint rather than repeated across per-endpoint pool members.

### Changed
- Performance: `DedupSet` omits per-entry timestamp storage in capacity-only
  mode (`window == 0`, halving ring memory); mirrored publishing clears settled
  payload slices so queued wrappers do not retain large payloads;
  `Subscriber.Stats()` keeps divergence candidates on the stack for up to eight
  endpoints; `WaitConnected` wakes immediately on connect/reconnect signals
  instead of 50 ms polling sleeps.

## [1.8.4] - 2026-10-23

### Fixed
- Error redaction now splits URL userinfo before percent-decoding each
  credential. An encoded colon in a username could previously leave a
  decoded password visible when an underlying error reported it separately.

### Added
- Shared Go/Rust behavioral fixtures for FIFO and age-bounded deduplication,
  custom keys, subscriber admission order, empty payloads, cross-subject
  sharing, and percent-encoded URL credentials.
- Regression coverage for healthy mirrored publishing bursts and message
  byte counters with NATS headers.

### Changed
- Document coordinated minor releases and independent patch releases for the
  two implementations, while retaining the Go 1.25 minimum.
- Clarify the mirrored publisher's two shutdown phases and the distinction
  between message-byte counters and total network traffic. No data-path change.

## [1.8.3] - 2026-10-15

### Changed
- Test only: `TestMirroredPublishQueueFullAccounting` waits for the send
  lines' slot reservations instead of the channel length, which could still
  be taken a moment after a message left the channel (one flaky release run).

## [1.8.2] - 2026-10-15

### Fixed
- `Stop` racing an in-flight initial dial could leave a live connection behind
  (and `Start` returned nil): `Start` now checks the stopped flag after the
  dial and again after installing the connection, discards the connection
  when `Stop` won and returns `ErrStopped`; `WaitConnected` reports
  `ErrStopped` instead of a lingering socket's readiness.
- A subscription the server rejected (a permissions violation on the subject)
  stayed silently idle forever: the connection was fine, the local handle
  looked valid, and nothing retried. The rejection nats.go reports through
  its async error callback now triggers a probe of the endpoint's current
  state (a temporary subscription on the same subject with a discarding
  handler, one flush round trip, the connection's LastError before and
  after): the server answers a rejected SUB with -ERR before the PONG, so
  the probe decides from the server's answer now, however late the callback
  itself arrived. A rejected probe drops the handle (`Stats.Diverged` shows
  the endpoint as unaligned) and the SUB is re-sent on the rebuild backoff
  schedule seeded by the number of consecutive rejections (2s doubling to
  30s); an accepted probe (a stale error) changes nothing. An ACL repaired or
  revoked by a server config reload takes effect without any caller action;
  a publish violation, another subject (names are %q-decoded) or another
  connection is ignored. The probe runs without the subscription lock, so a
  stalled endpoint delays only itself. Detection is asynchronous: it follows
  the callback, not `Start`. The server's subscription limit
  (`ErrMaxSubscriptionsExceeded`) is deliberately not auto-recovered (it is a
  shared sentinel without a subject, and a probe would itself be rejected at
  the limit): it stays an operator-visible log line. New log line
  `[natslink] subscription rejected by server, retrying`.

### Changed
- Startup: a subscriber's workers run before any endpoint is dialled, so an
  endpoint that connects early never fills a queue nobody drains while another
  endpoint is still dialling; endpoints and pool members are dialled with
  bounded concurrency (at most 8 in flight), so startup takes the slowest
  batch instead of the sum of every member's dial. A configuration failure
  still rolls back every connection that succeeded, late finishers included.
  `Start` is single-shot per instance: a second call returns
  `ErrAlreadyStarted` without touching the running endpoints.

## [1.8.1] - 2026-10-15

### Changed
- Failed publishes on the common nats.go sentinels (`ErrReconnectBufExceeded`,
  `ErrMaxPayload`, ...) no longer pay a regexp pass in `redactError` when the
  message cannot contain a URL: about 70 ns and one allocation instead of
  about 800 ns and four. Credential-fragment and structured URL redaction are
  unchanged (`BenchmarkRedactError`).
- Pool routing keeps its fallback candidates on the stack for up to eight
  members, so a reconnect or rebuild window no longer adds an allocation to
  every publish (`BenchmarkPoolRoutingAllDisconnected`).

## [1.8.0] - 2026-10-14

### Added
- `DedupSet` (`NewDedupSet(entries, window)`) and `SubscriberOptions.Dedup` /
  `DedupKey`: opt-in, allocation-free deduplication of byte-identical payloads
  at the delivery entry point (after `Gate`, before the queue). A general
  byte-level filter for any subscriber: one set per subscriber, one shared by
  several (identical payloads on different subjects then collapse too), one
  for a whole process, or `Seen` called directly on any path; the typical case
  is a mirrored subscription delivering each message once (first copy wins).
  FIFO set of 64-bit `hash/maphash` values with an optional age bound. New
  `Stats.Deduped` counter and `deduped=` field in the status line.
- `NewMirroredPublisher(urls, opts)`: one publishing connection per endpoint,
  at most 5 endpoints, returned as a `*PublisherPool`.
- `ErrQueueFull`, returned by a mirrored pool when no endpoint queue could
  take the message.
- Benchmarks: `BenchmarkMirrorEndToEnd` (lossless, barrier-paced delivery
  through a mirrored subscriber on two servers) and
  `BenchmarkMirrorPublishRejected` (overload rejection cost);
  `BenchmarkHotMirrorPublish` reports `rejected/op` instead of failing under
  expected overload, `BenchmarkHotSubscriberDispatch` reports `consumed/s`
  (completed handler work) next to its per-attempt `ns/op` and `dropped/op`.

### Changed
- Mirrored publishing is now parallel: a `PublisherPool` with two or more
  endpoints gives each endpoint its own bounded send queue (4096 messages,
  16 MB) and goroutine. `Publish` copies the message once, hands it to every
  queue without blocking and returns `nil` as soon as any queue accepts; a
  stalled endpoint backs up and, when full, drops only its own copies. Send
  failures surface in the members' `Stats.Dropped`, a backlog in their
  `QueueLen` / `QueueCap`, queue discards in the new `Stats.QueueDropped`
  (`queue_dropped=` in the status line), and the pool-level `Dropped` (every
  endpoint failed) is settled asynchronously. On `Stop` each send goroutine
  flushes its queue before exiting; the send lines are waited for in parallel,
  bounded by one stop grace in total; `Publish` and `Stop` are ordered so an
  accepted message is never left in a queue, and a concurrent second `Stop`
  waits for the one stop sequence. Single-endpoint pools keep the synchronous
  `Publish`.
- Every mirrored constructor given a single URL degrades to its plain
  counterpart: `NewMirroredPublisher` → `NewPublisherPool(1, opts)`,
  `NewMirroredPublisherPool` → `NewPublisherPool(n, opts)`,
  `NewMirroredSubscriber` → `NewSubscriber` (plain naming, no `-e0`).
- A mirrored publish that no endpoint can admit (queues full by entries or by
  bytes, or a payload over the 16 MB bound) is rejected before the payload is
  copied: a queue slot and the bytes are reserved per endpoint first and the
  copy is made only when at least one endpoint has room, so shedding load
  costs nothing proportional to the payload (about 15 ns and no allocation
  regardless of size). `NewMirroredPublisherPool` accepts at most 64 endpoints.
- `Stats()` on a subscriber no longer holds the subscription lock while
  asking each connection whether it is closed, so a scrape stalled on one
  endpoint's connection lock cannot block another endpoint's rebuild setup;
  the merged snapshot also computes the shared state once instead of once per
  endpoint.
- A subscription subject with a non-terminal `>` token (`a.>.b`) is rejected
  at construction instead of being accepted locally and then rejected by the
  server on every rebuild.
- README: mirroring no longer says deduplication always belongs to the
  consumer; byte-identical copies can be collapsed in the library, content-level
  deduplication still cannot.

## [1.7.0] - 2026-10-14 [YANKED]

Tagged and withdrawn the same day; its content ships in 1.8.0 together with
the parallel mirrored publisher. Do not depend on this version.

## [1.6.1] - 2026-10-07

No library code change; CI and release-process maintenance.

### Changed
- CI runs with `GOTOOLCHAIN=local`, so the Go 1.25 matrix job fails for real
  when the `go` directive is raised instead of silently downloading a newer
  toolchain.
- GitHub Actions bumped: `actions/checkout` v7, `actions/setup-go` v7,
  `softprops/action-gh-release` v3.
- Dependabot ignores nats.go minor and major updates: nats.go 1.54 requires
  Go 1.26 and this module stays on Go 1.25 for now.
- `CONTRIBUTING.md`: the release procedure goes through a pull request.

## [1.6.0] - 2026-10-06

First public release as a standalone Go module at
`github.com/Jolly23/natslink`. No API or behaviour change over 1.5.2.

### Added
- GitHub Actions: formatting, vet, unit tests with the race detector, a full
  integration run against two NATS servers, `govulncheck`, and a tag-driven
  release workflow that checks the tag against `natslink.Version`.
- `CONTRIBUTING.md`, `Makefile` targets for local unit and integration runs.

## [1.5.2] - 2026-10-05

### Fixed
- Credential redaction could be bypassed when `net/url` failed to parse a URL
  whose userinfo contained double quotes, backslashes, control characters or
  non-ASCII: `*url.Error` re-renders the raw URL with `%q`, so the escaped form
  no longer matched the literal replacement and the credential survived in the
  wrapped error. Errors carrying a `*url.Error` are now re-rendered from a
  redacted copy (`Op` and the underlying classification preserved; `errors.As`
  yields the redacted copy), and the textual fallback also masks the quoted
  (`%q` / `%+q`), percent-encoded and split user / password forms, with the
  URL regex stopping only at whitespace. Fragments of `invalid URL escape`
  errors are replaced wholesale. Redaction material is cached per URL, which
  also makes the failed-publish error path cheaper.

## [1.5.1] - 2026-10-05

### Fixed
- `Resume` that failed to subscribe on some endpoints (or `Pause` that failed
  to unsubscribe) left those endpoints permanently out of sync when the
  connection stayed healthy and no rebuild happened. Both now flip the paused
  state, return the joined errors, and hand the failed endpoints to a single
  healer goroutine that retries with the rebuild backoff until every live
  endpoint matches the paused state or `Stop` is called.

### Added
- `Stats.Diverged`: number of live endpoints whose subscription state disagrees
  with the paused state.
- Logs `[natslink] subscribe retried after failed resume`,
  `unsubscribe retried after failed pause`,
  `subscription reconcile failed, retrying`.

## [1.5.0] - 2026-09-24

### Added
- `Subscriber.Pause()` / `Resume()` / `IsPaused()` and `Stats.Paused` /
  `Stats.Pauses`: withdraw and restore the subscription at runtime without
  dropping the connection, so interest is removed upstream and no bandwidth is
  spent on a stream the host does not need for a while. A rebuild during a
  pause does not subscribe; nats.go's reconnect never revives an UNSUBed
  subscription.

## [1.4.1] - 2026-09-04

### Fixed
- Error redaction now covers every surface: `Probe`, `Start`, connection
  events, `WaitConnected` and `Publish`, including URLs re-rendered by the
  underlying parser on invalid ports or percent sequences, and encoded /
  decoded tokens. Redacted errors keep `errors.Is` classification but no longer
  expose an `Unwrap` chain to the raw error.

### Changed
- Dependencies pinned to nats.go 1.53.1 (with compress 1.20.0, x/crypto
  0.55.0) while keeping the `go` directive at 1.25.

## [1.4.0] - 2026-08-25

### Added
- `SubscriberOptions.Gate func() bool`: a per-message admission check at the
  delivery entry point, applied before enqueueing in all dispatch modes, with
  drops counted in `Stats.Gated`.

## [1.3.3] - 2026-08

### Changed
- Minor hardening and documentation; no API change.

## [1.3.2] - 2026-07-10

### Fixed
- Connections now ignore cluster gossip (`IgnoreDiscoveredServers`). A client
  had drifted to a remote cluster member advertised via `connect_urls` and
  never returned to its configured endpoint. The server pool contains only the
  URLs you configure.

## [1.3.1] - 2026-07-11

### Fixed
- `Stop()` is bounded to `stopGrace` (5 s) per connection: drain and close run
  on a side goroutine so a stalled peer holding the connection lock cannot hang
  shutdown. Pools stop members in parallel.
- Per-write socket deadline cut from nats.go's 60 s default to 5 s
  (`flusherTimeout`), so a wedged write can no longer blind the heartbeat for a
  minute.

## [1.3.0] - 2026-07

### Added
- Mirroring: `NewMirroredPublisherPool` / `NewMirroredSubscriber` fan one
  subject out to several independent NATS endpoints while returning the plain
  pool / subscriber types.
- `MustProbeEach`.

## [1.2.x] and earlier - 2026-06/07

- `Subscriber`, `Publisher`, `PublisherPool` with health-first two-pass routing,
  exponential-backoff reconnect without a retry cap, `IgnoreAuthErrorAbort`,
  rebuild after a permanent close, 3 s × 2 heartbeat probing, bounded worker
  pool with visible drops, `SyncMode` and `GoPerMessage` dispatch, periodic
  status reporting, `Probe` / `MustProbe`.

[Unreleased]: https://github.com/Jolly23/natslink/compare/v1.9.0...HEAD
[1.9.0]: https://github.com/Jolly23/natslink/compare/v1.8.4...v1.9.0
[1.8.4]: https://github.com/Jolly23/natslink/compare/v1.8.3...v1.8.4
[1.8.3]: https://github.com/Jolly23/natslink/compare/v1.8.2...v1.8.3
[1.8.2]: https://github.com/Jolly23/natslink/compare/v1.8.1...v1.8.2
[1.8.1]: https://github.com/Jolly23/natslink/compare/v1.8.0...v1.8.1
[1.8.0]: https://github.com/Jolly23/natslink/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/Jolly23/natslink/compare/v1.6.1...v1.7.0
[1.6.1]: https://github.com/Jolly23/natslink/compare/v1.6.0...v1.6.1
[1.6.0]: https://github.com/Jolly23/natslink/releases/tag/v1.6.0
