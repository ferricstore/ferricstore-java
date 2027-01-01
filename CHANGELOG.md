# Changelog

## Unreleased

## 0.13.0 - 2027-01-01

- Added `ferricstore2` `0.2.18` support across native TCP/TLS and HTTP/HTTPS (JSON and MessagePack),
  and updated `scripts/ensure-ferricstore2.sh` to pin `ferricstore2` `v0.2.18`:
  - **Preferred States (ADR-066, requires `ferricstore2` `0.2.18+`):**
    - Negotiates `claim_state_preference` in `NegotiatedCapabilities`; refuses `preferStates`
      locally on older native servers (and maps older HTTP refusals) with
      `ClaimPreferenceUnsupportedException` (`requires ferricstore2 0.2.18 or newer`).
    - Added `preferStates` to `ClaimDueOptions` (also covering `CompleteAndClaimOptions` and
      `PushSubscriptionOptions`), `QueueWorker`, and `WorkflowWorker` (static lists and dynamic
      `Supplier<List<String>>`), sharing `preferWindowMs`, validating 1..16 unique non-empty
      states, refusing `"running"` and `"any"`, checking state scope and the 64-combination
      partition-by-state bound, and refusing `preferStates` on `reclaim` / `reclaimJobs`.
    - Encodes bit `0x40` in compact binary claim bodies (`0x0203`, `0x025C`, `0x025D`) and
      `PREFER_STATES <n> ...` in text form.
  - **Worker Heartbeat & Opt-In Worker Pool (ADR-067, requires `ferricstore2` `0.2.18+`):**
    - Negotiates `worker_heartbeat` in `NegotiatedCapabilities`; refuses locally on older servers
      with `WorkerHeartbeatUnsupportedException`.
    - Added typed client methods `workerHeartbeat(WorkerHeartbeatOptions)` (`FLOW.WORKER_HEARTBEAT`,
      `0x0263`), `workerLeave(String, String)` (`FLOW.WORKER_LEAVE`, `0x0264`), and
      `listWorkers(...)` (`FLOW.WORKERS`, `0x0265`) with `WorkerHeartbeatOptions`,
      `WorkerHeartbeatResult`, `ListWorkersOptions`, `PoolWorkerInfo`, and `WorkerPoolList`.
    - Added opt-in `WorkerPoolOptions` (`workerPool(...)`, off by default) to `QueueWorker`,
      `WorkflowWorker`, and `PushSubscriptionOptions`, with fail-fast startup heartbeat, unique
      per-instance pool member names when `worker` is omitted, periodic `ttlMs / 3` heartbeats,
      `settling`-aware adoption, automatic partition slicing to
      `min(16, 64 / max(1, preferStates.size()))`, and clean best-effort `FLOW.WORKER_LEAVE` after
      finishing/releasing held Flows on close or drain.
    - Hardened push subscription preference switches (`FlowPushSubscription.updatePreferences(...)`
      and pool-driven rotation) with zero-leak draining: opens the replacement stream with zero
      initial credits, routes all subsequent `grantCredits` calls to the replacement stream, keeps
      the previous stream open until its remaining credits are consumed before unsubscribing
      (automatically transferring unused credits if a draining stream closes early; up to the
      previous stream's remaining credits may still arrive under the prior preference while
      draining), retries refused or failed pool switches on every subsequent heartbeat without
      killing the heartbeat scheduler, and sends best-effort `FLOW.PUSH.UNSUBSCRIBE` in
      `NativeExecutor` when a subscribe fails with unknown delivery outcome
      (`RequestDelivery.UNKNOWN`, e.g. timeout or cancellation).
  - **Finished Flow S3 Archive (ADR-068, requires `ferricstore2` `0.2.18+`):**
    - Negotiates `flow_archive` in `NegotiatedCapabilities`; refuses all archive commands and
      policy `ARCHIVE` updates locally on older servers with `FlowArchiveUnsupportedException`.
    - Added type-level `archive(String)` and `clearArchive()` (`ARCHIVE NONE`) to
      `FlowPolicyOptions`, decoded `archive` on `policyGet` / `installPolicy` responses, and added
      `FlowPolicy.from(...)`.
    - Added typed client methods `archiveStatus(...)` (`0x0266`), `archiveGet(...)` (`0x0267`),
      `archiveList(...)` (`0x0268`), deduplicating `iterateArchiveList(...)`, `archiveRestore(...)`
      (`0x0269`, including `ArchiveLaterRunUnavailableException`), and `archiveErase(...)`
      (`0x026A`, 60-second default timeout) with `ArchiveStatusOptions`, `ArchiveStatus`,
      `ArchiveClassStatus`, `ArchiveGetOptions`, `ArchivedFlow`, `ArchiveLocation`,
      `UnreadableArchivePack`, `ArchiveListOptions`, `ArchiveListPage`, `ArchivedFlowSummary`,
      `ArchiveRestoreOptions`, `ArchiveEraseOptions`, and `ArchiveEraseResult`.
- Fixed a JDK 17 TLS HTTP/1.1 keep-alive close race: `HttpExecutor` now marks completed exchanges
  before completion callbacks run and skips cancelling already-done futures, and
  `LoginRenewal.close()` lets already-dispatched `ACL RENEW` futures complete and be discarded
  instead of cancelling in-flight HTTP/1.1 exchanges and tearing down pooled keep-alive TLS
  sockets shared with subsequent client requests.

## 0.12.0 - 2026-12-31

- Added the temporary logins API on `FerricStoreClient` for `ferricstore2` `0.2.17`+:
  `issueTemporaryLogin(IssueTemporaryLoginOptions)`, `renewTemporaryLogin(String, long)`,
  `revokeTemporaryLogins(RevokeTemporaryLoginsOptions)`, and `listTemporaryLogins(...)` (with
  `TemporaryLogin`, `IssuedTemporaryLogin`, `TemporaryLoginRenewal`, `IssueTemporaryLoginOptions`,
  `ListTemporaryLoginsOptions`, `RevokeTemporaryLoginsOptions`, and `LoginExpiringEvent`).
  `TemporaryLogin.toString()` always redacts passwords as `[REDACTED]`.
- Added automatic zero-config temporary-login self-renewal to `QueueWorker`, `WorkflowWorker`
  (including `runOnceAsync`), and `FlowPushSubscription`:
  - Sends zero extra commands for unauthenticated or `default` clients, and disables renewal
    silently after one probe for static users or fixed-lifetime logins issued without `MAX`.
  - Uses monotonic (`System.nanoTime()`) scheduling calibrated from HTTP `Date` headers or claimed
    Flow lease deadlines so host clock skew cannot delay renewal, with randomized 40%–60% TTL
    delays and exponential backoff on transient errors.
  - Enters graceful drain when `expiresAtMs >= maxExpiresAtMs` (`max_lifetime_reached`) or when
    credentials are revoked/expired (`revoked_or_expired`), stopping new claims, releasing
    unstarted Flows when credentials remain valid, letting in-flight handlers finish cleanly,
    setting `session.isDraining()`, and invoking `onLoginExpiring` once.
  - Hardened `NativeExecutor` reconnect `AUTH` to stop immediately on `WRONGPASS`/`NOAUTH`
    without spinning.
- Migrated CI workflows, native and authenticated TLS HTTP integration test runners, benchmarks,
  and documentation exclusively to the pinned single-binary Rust `ferricstore2` server (now pinned
  to `v0.2.17` with SHA-256 verification via `scripts/ensure-ferricstore2.sh`), removing the legacy
  Docker Compose setup and obsolete key-value-only docs and integration tests.

## 0.11.0 - 2026-12-27

- Added a checker that finds mistakes in workflow code before it runs: a state without a handler, a
  loop without an end, an outcome that is not returned, a handler that returns `null`. It also points
  at work that a second run of a handler would do twice: calls without an idempotency key, keys that
  change with each run, and SQL such as `x = x + 1`. It reads the code only, and needs no server:
  `mvn -q compile exec:java -Dexec.mainClass=com.ferricstore.check.Main`. See
  [Check a workflow](docs/check.md).
- Corrected two guides. A workflow handler that returns `null` ends its Flow as `failed`; the Flow is
  not held until its lease ends. And a `ChildSpec` has no state and no start time: a child starts in
  `queued`.
- Fixed two examples. `SignalsExample` stopped with an `IllegalArgumentException`, because its signal
  did not say from which states it moves the Flow. `OrderWorkflowExample` moved to a state that no
  handler serves.
- Fixed `WaitForChildrenOutcome` with per-child `values` being double-encoded (or throwing
  `ClassCastException` with strict codecs) in `FLOW.SPAWN_CHILDREN` (`ITEMS_EXT`), and audited Flow
  encoding paths so pre-encoded worker values are never encoded twice.
- Pre-encode `WaitForChildrenOutcome` shared `values` alongside child payloads and per-child values
  so an unstorable shared value fails the Flow cleanly instead of crashing the worker.
- Background `LeaseRenewal` now tracks lease changes from `ctx.step`, `ctx.advance`
  (`DurableStepOptions`), and manual `FerricStoreClient.extendLease` calls, updating both the
  renewed `leaseMs` and timer cadence so longer leases are not shrunk and shorter leases are renewed
  before expiry. Hardened `LeaseRenewal` against claim-supplier exceptions, null lease tokens, and
  timer thread starvation from blocking custom `CommandExecutor` implementations.
- Fixed `NativeExecutor.openPushSubscription` cancelling the shared replacement future when one
  caller is interrupted and wrapping reconnect `IOException` as a generic `FerricStoreException`
  instead of `NativeProtocolException` (`RequestDelivery.NOT_SENT`).
- Fixed `WorkflowWorker` with empty `states` and `blockMs > 0` sending `FLOW.CLAIM_DUE` without a
  `STATE` filter; it now returns `0` cleanly without claiming.
- Hardened `NativeExecutor` reconnect and retry lifecycle: closing the root executor now cancels
  pending retries scheduled on retired replacements (including `pipelineOnReplacementAsync`),
  pre-write `GOAWAY`/disconnect retries are bounded with backoff (preventing tight spin even on
  `BLOCK 0` commands), `completeAndClaimAsync`, `flowQueryAsync`, and `openPushSubscription` retry
  pre-write disconnects on the replacement connection, and internal `GoAwaySignal` is never exposed
  as `getCause()`.
- `RawCodec` and `StringCodec` (`PlainText.encode`) now register Jackson modules present on the
  classpath and explicitly serialize `java.time` (`TemporalAccessor`, `TemporalAmount`, `ZoneId`)
  as ISO-8601 JSON strings and `Optional` / primitive optionals as unwrapped JSON values (or
  `null`) when those modules are absent, while continuing to reject unserializable POJOs with
  `FerricStoreException` instead of silently falling back to `Object.toString()`.
- `NativeExecutor` now enforces the server-advertised `limits.max_frame_bytes` (including the
  24-byte frame header) locally before writing single requests, refusing oversized frames with
  `NativeProtocolException` (`RequestDelivery.NOT_SENT`) without closing the shared connection;
  `QueueWorker` and `WorkflowWorker` catch locally refused oversized outcomes and fail only that
  single Flow cleanly so sibling jobs continue unaffected.
- Scoped duplicate map-key first-wins tolerance in `NativeValueCodec` to non-OK error frames so
  normal `OK` responses and standalone maps keep strict duplicate-key rejection.
- Treated `ReleaseOutcome` with `runAtMs == 0` as immediately ready in worker polling loops, stopped
  counting bounced unhandled crashed Flows as applied in `WorkflowWorker`, and updated stale
  `FerricStoreClient.extendLease` Javadoc.

## 0.10.0 - 2026-12-26

- A workflow worker no longer runs the handler of the wrong state after a crash. A claim for one
  state also brings Flows whose lease ran out in another one, and the worker ran the handler of the
  state it had asked for: an order whose worker died in `charge` could be shipped without a charge.
  It now runs the handler of the state the Flow is in, and puts the Flow back when it does not work
  on that state. So a state that `step` or `advance` moves to needs a handler.
- **The native client connects again.** After a lost connection the commands that were on their way
  throw a `NativeProtocolException` as before, and the next command opens a new connection. Until now
  every later command failed until you made a new client. Requests that had not been sent yet go to
  the new connection by themselves. Transactions, Pub/Sub and push subscriptions still end with their
  connection.
- **Workers keep a Flow for as long as its handler runs**: they renew the lease each time a third of
  it has gone. `leaseRenewal(false)` turns that off. `QueueWorker` gains `leaseMs`, and both workers
  gain `blockMs`, which waits at the server for work instead of asking again and again.
- **Changes what is stored**: `RawCodec` and `StringCodec` store a map, a list, an array or a record
  as JSON text, and no longer as its `toString()`. `StringCodec` stores a `byte[]` as it is.
- **Changes what is stored**: `new JsonCodec()` sorts the keys of maps, so the same data always has the
  same bytes. An `enqueue` or `start` that came twice was refused with "flow idempotency conflict".
- **Changes what a worker does**: a workflow handler that returns `null`, and a handler whose result
  the codec cannot store, end the Flow as failed. The first wrote nothing, and the second stopped the
  worker.
- Batch calls (`completeMany`, `retryMany`, `failMany`, `transitionMany`, `cancelMany`) answer one entry
  for each Flow, and a list of `error` and the reason for one that was refused. When the first one was
  refused, the answer was misread as "failed to decode JSON payload", or as empty records.
- `RetryOutcome.runAtMs` of a queue worker, and `ttlMs` of `CompleteOutcome` and `FailOutcome`, are
  sent. They were dropped.
- A Flow that a handler releases without a time is not claimed again in the same poll.
- A command that waits at the server, such as `BLPOP` or a claim with `blockMs`, no longer holds up
  other commands of the same client.
- Refusals of governance commands by FerricStore 0.12.26 can be read, and no longer end the
  connection.
- **The clock of the server counts.** A command for one Flow, and every claim, carries a time only when
  you set `nowMs` or `runAtMs`. They used to carry the clock of your machine: a claim that waited at
  FerricStore never saw work that was put in after the wait began, and work of a machine whose clock
  ran ahead started late. The batch calls (`createMany`, `completeMany` and the others) still send
  your machine's clock.
- `spawnChildren` with `waitMode("none")` needs no `failure` state any more. The five-argument
  `spawnChildren` is deprecated: it had no way to name them, so no server ever took it.
- `signal` takes `null` for no values and no states, and says that a move needs `ifState`.
- `createMany` keeps the shared values when an item has values of its own.
- Values over 64 KiB come whole on ferricstore2, unless you give a `maxBytes`: from `valueMGet`,
  `childResults` and `ctx.value`, which answered a map with the size, and from a `step` that was done
  before, which failed.
- `Queue.enqueueMany` is idempotent, as `enqueue` is.
- The payload and the values of a schedule's target go through the client's codec. A `byte[]` is
  stored as it is.
- `FerricStoreTransaction.aborted()` tells a transaction that `WATCH` stopped from an empty one.
- `client.tdigest()` reads the `nan` of an empty digest. `FerricStoreErrors` no longer takes
  `BUSYGROUP` for an overloaded server. `ferricstoreHotness` returns every prefix.
- Cancelling a request, or its timeout, while the request was being written no longer closes the
  shared connection when the write completes: other requests on it failed with `native connection is
  closed`. A write that stays blocked still closes it, a quarter of a second later.
- Documentation: every public class, method, option and exception of the three modules has a comment
  with what it is for, its limits and an example. The README is a front page now, and its contents
  are in guides under `docs/`, with new ones for concepts, workflows, retries, signals, schedules,
  governance, production, troubleshooting, Spring Boot and Spring Statemachine. The build fails when
  a comment is missing or an example does not compile. This changed no behaviour.

## 0.9.0 - 2026-12-24

- `FlowQueryException`: a refused FQL1 query says what is wrong. The message carries the server's
  code, position, detail and hint, and `code()`, `detail()`, `hint()`, `position()`
  (`FlowQueryErrorPosition`, counted from 1) and `context()` give them one by one. `flowQuery`,
  `flowQueryAsync`, `queryIndexes` and the ready-made queries (`list`, `terminals`, `failures`,
  `stuck`, `byParent`, `byRoot`, `byCorrelation`) throw it.
- **Changes what you catch**: these calls used to throw a refused query as `NativeServerException` or
  `HttpCommandException`. That answer is now the `getCause()` of the `FlowQueryException`. All three
  extend `FerricStoreException`. An overloaded server still throws `OverloadedException`.
- `flowQuery` and `flowQueryAsync` take `null` for no parameters, name the parameter whose value is
  `null`, and refuse a query above 16 KiB before it is sent.
- The README explains FQL1 with its common mistakes, `FLOW.HISTORY`, and how to run an embedded
  `ferricstore2` node.

## 0.8.0 - 2026-12-23

- Release claimed Flows (`ferricstore2` 0.2.11+): `FerricStoreClient.release` (`ReleaseOptions`) and
  `releaseMany` (`ReleaseManyOptions`, `ReleaseManyResult`, `ReleaseItemFailure`) hand leased Flows
  back with no attempt spent, with an optional `runAtMs` and a `reason` of up to 64 bytes. A queue or
  workflow handler does the same by returning `Outcomes.release(reason)` (`ReleaseOutcome`).
  `FlowPolicyOptions.maxReleases` limits how often, `FlowRecord.releases()` counts, and
  `QueueWorkerResult` gains `released`; the previous constructors stay. `FlowCommand` gains RELEASE
  and RELEASE_MANY (`0x0261`, `0x0262`). In a group, the commands need `CLUSTER.UPGRADE FINALIZE`
  first.
- `QueueWorkerSession.drain` and `WorkflowWorkerSession.drain` (`WorkerDrainResult`) close a session
  and hand its Flows back: those not started at once, those still running when the timeout (25
  seconds) is up, after their handlers are interrupted.
- Preferred partitions (`ferricstore2` 0.2.12+): `ClaimDueOptions.preferPartitions` names up to 16
  partitions a claim takes Flows from first, best first, and `preferWindowMs` bounds how long another
  Flow can be passed over for them; the previous constructors stay. `QueueWorker` and
  `WorkflowWorker` take the same, with a `Supplier` where the preference changes. `completeAndClaim`
  and `openPushSubscription` prefer too. On an older native server such a claim throws
  `ClaimPreferenceUnsupportedException` before anything is sent.
  `NegotiatedCapabilities.claimPreference()` tells whether the server can.
- `QueueWorker.partitionKey` takes Flows of one partition, or of all with `ANY`. Until now a queue
  worker took only Flows created without a partition.
- **Fixed, and changes what you catch**: the typed exceptions are thrown now. No server refusal ever
  reached them: every one came as `NativeServerException` or `HttpCommandException`. Those with a
  type of their own (`FlowAlreadyExistsException`, `FlowNotFoundException`, `StaleLeaseException`,
  `FlowWrongStateException`, `LockHeldException`, `LockNotOwnedException`, `OverloadedException`,
  `InvalidCommandException`) are thrown as it, with the old exception as `getCause()`. Code that
  catches `NativeServerException` or `HttpCommandException` for one of these has to catch the type,
  or `FerricStoreException`. Other refusals are thrown as before. `OverloadedException` gains
  `retryAfterMs()` and `delivery()`.
- Over HTTP, one create is sent as `FLOW.CREATE`, no longer as a batch of one: in MessagePack
  (`compact(true)`), FerricStore 0.12.x answers a batch with a refused item with HTTP 500, so a
  duplicate came as `HttpTransportException`. A pipeline of several creates still gets that answer.
- A durable step refused for a lost claim fails with that type instead of
  `DurableMutationOutcomeUnknownException`. A workflow handler that gets such an error about another
  Flow still has its own Flow retried.
- **Changed**: over native TCP/TLS, the blocking `FerricStoreClient.pipeline` sends its commands as
  one batch, as `pipelineAsync` and HTTP do. It used to send one, wait for the answer and send the
  next. The commands still run in order, but one that is refused no longer stops those after it in
  its batch: they run, and the pipeline throws the first refusal. The answers of a batch have to fit
  the server's response limit (64 MiB by default) together. A command that waits on the server, such
  as a claim with `BLOCK`, still goes alone, and a transaction still queues one command at a time.
- Fixed: a native pipeline larger than the server's frame limit (16 MiB by default) is sent as
  several batches. `pipelineAsync` sent it as one, and the server closed the connection.
- Fixed pre-release concurrency, blocking budget, `GOAWAY`, and `FLOW.RELEASE` edge cases: eliminated
  an async lost-claim completion race in durable step preflight and a concurrent `drain()`/`close()`
  race in worker sessions; honored blocking command deadlines (including `FLOW.RECLAIM`,
  `COMMAND_EXEC`-wrapped commands, and option-aware claim/schedule parsing) and isolated blocking
  commands and transaction sessions in native `pipelineAsync`; refreshed the negotiated
  `maxRequestFrameBytes` limit on `GOAWAY` reconnect (delegating draining pipelines to the
  replacement connection before batching); and encoded `FLOW.RELEASE` (`0x0261`) on the structured
  typed-map frame fast path.

## 0.7.0 - 2026-12-12

- `FerricStoreClient.completeAndClaim` / `completeAndClaimAsync` (`CompleteAndClaimOptions`,
  `CompleteAndClaimResult`, `CompleteItemFailure`, `CompleteItemsException`,
  `FlowCompleteAndClaimUnsupportedException`): completes claimed jobs and claims the next batch in
  one `FLOW.COMPLETE_AND_CLAIM` (opcode `0x025C`, codec `flow_complete_and_claim_v1`) round trip on
  servers that advertise it (`ferricstore2` 0.2.2+), with safe local-only fallback to
  `completeMany` + `claimJobs` on older servers (or `noFallback(true)` refusal).
- Credit-based Flow push delivery (`FerricStoreClient.openPushSubscription`,
  `PushSubscriptionOptions`, `FlowPushSubscription`, `FlowPushUnsupportedException`,
  `FlowPushClosedException`): subscribes via `FLOW.PUSH.SUBSCRIBE` (`0x025D`), receives pushed job
  batches (`0x0260`, `flow_push_batch_v1`), refills credits with `FLAG_NO_REPLY`
  `FLOW.PUSH.CREDIT` (`0x025E`), and unsubscribes via `FLOW.PUSH.UNSUBSCRIBE` (`0x025F`).
- Native compact Flow codecs: `HELLO` now negotiates `flow_claim_jobs_v1` (`0x80`),
  `flow_query_result_v1` (`0xA0`), and `flow_record_v1` (`0x84`) without setting
  `compact_flow_responses: true` (preserving full-record claims on Elixir servers) and decodes
  server-advertised `flow_complete_and_claim_v1` (`0x8A`) and `flow_push_batch_v1` (`0x8B`);
  `FLOW.VALUE.MGET` sends compact `0x9D`, `FLOW.GET` routes directly on opcode `0x0202`, compact
  `claimJobs` sends `0x91`, and `FLOW.FAIL_MANY` / `FLOW.RETRY_MANY` / `FLOW.CANCEL_MANY` encode
  compactly (`0x92`/`0x93`, `0x97`/`0x98`, `0x99`/`0x9A`).

## 0.6.0 - 2026-12-05

- Flow forks (FerricStore 0.12.25+): `client.flowForks().fork(id, toEvent, group, arm,
  options)` copies a Flow as it stood at a history event into isolated runs of a
  fork group's arm; `get(group)` summarizes a group by arm and `cancel(group,
  reason)` closes it. `ClaimDueOptions.builder(...).fork(group, arm)` claims one
  arm (not with a partition). `FlowCommand` gains FORK, FORK_GET and
  FORK_CANCEL (0x0259-0x025B). `ClaimDueOptions` gains `forkGroup` and
  `forkArm`; the previous canonical constructor stays.

## 0.5.0 - 2026-12-04

- Queue workers and workflow handlers got a null payload above 64 KiB: a
  claim returns such payloads as a reference, and the SDK never read it.
  `claimDue`, `reclaim` and the async worker claim now read every omitted
  payload in one `FLOW.VALUE.MGET` per batch, so `job.payload()` and
  `ctx.payload()` are whole; a claim that sets `payloadMaxBytes` keeps its
  limit. `startAndClaim` gives back the payload its caller sent.
- `FlowRecord.payloadRef()`, `payloadSize()`, `payloadOmitted()` and
  `withPayload(Object)`: a read that leaves a payload out reports where it is
  and how big it is.
- `LargePayloadsExample` and a README section on large payloads.

## 0.4.0 - 2026-11-09

- Add `WaitForChildrenOutcome` (`Outcomes.waitForChildren` and
  `WaitForChildrenOutcome.builder`), which creates child Flows and parks the
  parent in one fenced command, from sync and async handlers. Add
  `FerricStoreClient.childResults` and `WorkflowContext.childResults`, which
  read a child group's statuses and every child's result or error in one value
  read. Fan-in needs FerricStore 0.11.19 or newer.
- `FanoutExample` waits for its children and reads their results. It used to
  spawn them and then transition the parent itself, which a fast child could
  race and which left the parent without the wait states FerricStore requires.
  CI now runs it against the server.

- Test against the immutable FerricStore OSS 0.12.19 image (from 0.12.18).
  The 0.11.4 compatibility floor remains unchanged.

## 0.3.1 - 2026-11-07

- Test against the immutable FerricStore OSS 0.12.18 image (from 0.12.17).
  The 0.11.4 compatibility floor remains unchanged.

- Publish with central-publishing-maven-plugin 0.12.0. GitHub's runners moved
  to Maven 3.10, which leaves local-repository files (`maven-metadata-local.xml`,
  `_remote.repositories`) in the Central bundle; 0.11.0 did not remove them, and
  Central rejected the 0.3.0 upload for them, so 0.3.0 never reached Maven
  Central. The bundle check now rejects any file that is not a versioned
  artifact file, and pull requests build and check the same bundle.

## 0.3.0 - 2026-11-01

Tagged but not published: Maven Central rejected the bundle (see 0.3.1), so
these changes first ship in 0.3.1.

- Route ZUNION, ZINTER, ZDIFF, ZINTERCARD and the other numkeys commands, ZMPOP,
  BLMPOP and BZMPOP by their first key instead of the count or timeout, for the
  sorted-set commands FerricStore 0.12.16 added.
- Add sharded Pub/Sub: `FerricStorePubSub.ssubscribe` and `sunsubscribe`, and
  `FerricStoreClient.spublish`. Shard messages arrive with kind `smessage`.
  Closing a session that used SSUBSCRIBE also leaves its shard channels; other
  sessions close as before, so older servers are unaffected.
- Refresh current-server integration and documentation pins to the immutable
  FerricStore OSS 0.12.17 image (from 0.11.24), so CI runs the sharded Pub/Sub
  integration test instead of skipping it.

## 0.2.4 - 2026-09-22

- Harden executor lifecycle handling and cancel outstanding native and HTTP
  executor work on close.
- Validate the release integration gates against FerricStore OSS 0.11.21 using
  its immutable published image pin.

## 0.2.3 - 2026-09-20

- Harden native and HTTP response handling so request deadlines cover blocked
  writes, response decoding, retries, GOAWAY/stateful sessions, delivery
  classification, and exception precedence.
- Validate the release integration gates against FerricStore OSS 0.11.20 using
  its immutable published image pin.

## 0.2.2 - 2026-09-19

- Explicitly request full records for record-mode Flow claim and reclaim calls;
  compact worker claims remain unchanged.
- Encode rewind attribution with the configured codec using supported `REASON`
  instead of the unsupported `REASON_REF` input.
- Reject unsupported claim/reclaim `valueMaxBytes` before dispatch, with an
  actionable error instead of silently losing the requested bound.
- Add wire and live-server regressions for retry-policy roundtrips, full claims,
  selected values and durable rewind attribution.

## 0.2.1 - 2026-09-01

- Reject malformed-Unicode durable step names before closure execution or
  network I/O, preventing replacement-character collisions in journal keys.
- Enforce Maven 3.9 and Java 17 in the default reactor build while retaining the
  stricter Java 21 static-analysis profile used by maintainers.

## 0.2.0 - 2026-09-01

- Add chainable `advance()` and durable `step()` APIs that infer workflow identity,
  lease, fencing token, partition, and logical state from a claimed job and return
  the refreshed claim plus the journaled result.
- Add type-safe Java replay decoding, including default-codec strings, JSON POJOs,
  custom result decoders, and durable `Void` results.
- Add framework-neutral `stateAsync(...)` workflow handlers and genuinely composed
  `CompletableFuture` workers on Java 17, with guarded per-context mutations and
  recovery-required cancellation semantics.
- Preserve worker lease and reclaim behavior, add partition-scoped workers, and
  prevent response-loss, interruption, cancellation, or final-mutation failures
  from issuing stale fallback writes.
- Cover worker takeover before commit, provider idempotency, response loss after
  commit through a real transport disconnect, waiting-state release, and real
  worker-session termination over native TCP/TLS and authenticated HTTP/1.1 and
  HTTP/2.
- Classify ambiguous native and HTTP command failures conservatively and classify
  all native local preparation failures as definitely not sent.
- Treat HTTP request timeouts after dispatch as outcome-unknown durable mutations,
  and reject direct or caller-runs closure execution before application code can
  block a transport completion thread.
- Atomically seal workflow contexts before their final mutation, poison claims on
  externally timed-out/completed mutations, and keep cancelled task bodies tracked
  until they actually exit.
- Claim worker jobs in concurrency-sized waves up to the configured batch size and
  drain every accepted sibling task before a failed poll returns.

## 0.1.4 - 2026-08-27

- Cover the complete typed FerricStore and FerricFlow command API with rich-argument
  integration tests over native TCP and authenticated TLS HTTP on Java 17 and 21.
- Route named values, extended and mapped batch items, and all supported terminal
  Flow mutations through the OSS typed payload contract.
- Preserve native multiplexing while bounding pipeline memory and sequencing oversized
  pipeline batches, with deterministic cancellation and response-decoding behavior.
- Correct `returnRecord` compatibility for OSS servers and reject unsupported retry
  named-value mutations locally without removing the existing builder API.

## 0.1.3 - 2026-08-26

- Bound HTTP capacity waiters and native multiplexed requests with configurable
  fail-fast pending limits, including Spring Boot configuration.
- Preserve real Java 17/21 concurrency over native TCP/TLS and authenticated
  HTTP/HTTPS while preventing burst-driven client memory growth.
- Add an explicit candidate-image integration gate for validating the SDK
  against the FerricStore OSS release being prepared.

## 0.1.2 - 2026-08-24

- Exercise real shared-client concurrency against the pinned FerricStore OSS
  image on Java 17 and Java 21 over native TCP and authenticated TLS HTTP,
  including atomic contention, response correlation, simultaneous server-side
  HTTP blockers, out-of-order native replies, and blocked-lane isolation.

## 0.1.1 - 2026-08-23

- Run the complete HTTP-compatible Java integration surface against an
  authenticated TLS listener in pull-request and Maven Central release gates.
- Support blocking list, sorted-set, stream, replication-wait, and FerricFlow
  polling commands as long-lived HTTP requests with validated timeout budgets.
- Reject direct and `COMMAND_EXEC`-wrapped connection-affine commands locally,
  preserve the native transport boundary, and document HTTPS test setup.
- Keep temporary TLS material in an owner-only directory, delete the CA key
  before container start, and expose only the server certificate/key read-only.

## 0.1.0 - 2026-08-23

- Published the SDK and Spring integrations under `io.github.ferricstore` Maven coordinates.
- Built the Java SDK as a Maven multi-module repo.
- Added `ferricstore-java` core client with codecs, typed FerricFlow commands, FerricStore native helpers, and store helpers.
- Added explicit durable queue and workflow APIs.
- Added concurrent worker execution with virtual-thread and custom executor support.
- Added `ferricstore-spring-boot-starter` auto-configuration.
- Added optional `ferricstore-spring-statemachine` adapter for graph validation with FerricStore-only workflow persistence.
- Added compile-checked examples.
- Added unit and opt-in integration tests.
- Added Docker Compose, CI, release docs, and API docs generation.
