# Python SDK Parity

This checklist tracks Java SDK parity against `ferricstore-python` on Rust `ferricstore2` (`v0.2.18`).

Legend:

- Done: typed Java API exists.
- Partial: usable, but Python has richer ergonomics or scheduling controls.
- Raw: use `client.command(...)`.

## Core Client

| Python SDK Surface | Java Status | Notes |
| --- | --- | --- |
| `FlowClient.from_url` | Done | `FerricStoreClient.connect`. |
| `command` | Done | Raw native-command escape hatch. |
| `pipeline` | Done | Takes command arrays. |
| `close` | Done | Closes the owned multiplexed native connection. |
| `RawCodec` / `JsonCodec` / custom codec | Done | `Codec` interface. |
| Typed server error mapping | Done | Common FerricStore errors mapped. |
| Backpressure on producer writes | Raw | Retry policy can be built above `create`/`createMany`; Java does not yet have Python's producer backpressure controller. |
| `autobatch` | Raw | Use batch mutation helpers directly. |

## FerricFlow Commands

| Command | Java Status | Notes |
| --- | --- | --- |
| `FLOW.CREATE` | Done | |
| `FLOW.CREATE_MANY` | Done | |
| `FLOW.VALUE.PUT` | Done | |
| `FLOW.VALUE.MGET` | Done | |
| `FLOW.SIGNAL` | Done | |
| `FLOW.CLAIM_DUE` | Done | Includes `claimDue` for records, `claimJobs` for compact lease items, `preferPartitions` (`ferricstore2` 0.2.12+), and `preferStates` (`ferricstore2` 0.2.18+). |
| `FLOW.RECLAIM` | Done | Includes `reclaim` for records and `reclaimJobs` for compact lease items. |
| `FLOW.EXTEND_LEASE` | Done | |
| `FLOW.TRANSITION`, `FLOW.TRANSITION_MANY` | Done | |
| `FLOW.COMPLETE`, `FLOW.COMPLETE_MANY` | Done | |
| `FLOW.COMPLETE_AND_CLAIM` | Done | `client.completeAndClaim` (fused native fast path on `ferricstore2`). |
| `FLOW.RETRY`, `FLOW.RETRY_MANY` | Done | |
| `FLOW.FAIL`, `FLOW.FAIL_MANY` | Done | |
| `FLOW.CANCEL`, `FLOW.CANCEL_MANY` | Done | |
| `FLOW.RELEASE`, `FLOW.RELEASE_MANY` | Done | `client.release`, `client.releaseMany` (`ferricstore2` 0.2.11+). |
| `FLOW.REWIND` | Done | |
| `FLOW.FORK`, `FLOW.FORK.GET`, `FLOW.FORK.CANCEL` | Done | `client.flowForks()`. |
| `FLOW.GET`, `FLOW.LIST`, `FLOW.TERMINALS`, `FLOW.FAILURES`, `FLOW.STUCK` | Done | |
| `FLOW.BY_PARENT`, `FLOW.BY_ROOT`, `FLOW.BY_CORRELATION` | Done | |
| `FLOW.INFO`, `FLOW.HISTORY` | Done | History includes event/time/version ranges, reverse order, cold history, projection consistency, values, and payload bounds. |
| `FLOW.QUERY`, `FLOW.STATS`, `FLOW.ATTRIBUTES`, `FLOW.ATTRIBUTE_VALUES` | Done | `client.flowQuery`, `client.flowInsights()`. |
| `FLOW.SPAWN_CHILDREN` | Done | |
| `FLOW.SCHEDULE.*` | Done | `client.flowSchedules()`. |
| `FLOW.EFFECT.*`, `FLOW.APPROVAL.*`, `FLOW.BUDGET.*`, `FLOW.CIRCUIT.*`, `FLOW.LIMIT.*` | Done | `client.flowGovernance()`. |
| `FLOW.POLICY.SET`, `FLOW.POLICY.GET` | Done | Includes replacement/CAS, indexed metadata, global retry, per-state retry, `maxReleases`, `archive` / `clearArchive` (`ferricstore2` 0.2.18+), and FIFO/parallel modes. |
| `FLOW.WORKER_HEARTBEAT`, `FLOW.WORKER_LEAVE`, `FLOW.WORKERS` | Done | `workerHeartbeat`, `workerLeave`, `listWorkers`, plus opt-in `WorkerPoolOptions` on `QueueWorker`, `WorkflowWorker`, and `PushSubscriptionOptions` (`ferricstore2` 0.2.18+). |
| `FLOW.ARCHIVE.STATUS`, `GET`, `LIST`, `RESTORE`, `ERASE` | Done | `archiveStatus`, `archiveGet`, `archiveList`, deduplicating `iterateArchiveList`, `archiveRestore`, and `archiveErase` (`ferricstore2` 0.2.18+). |
| `FLOW.RETENTION_CLEANUP` | Done | |
| Push delivery subscriptions | Done | `client.openPushSubscription` over native TCP/TLS. |
| Temporary logins (`ACL ISSUE`/`RENEW`/`REVOKE`/`ISSUED`) & zero-config worker self-renewal | Done | `issueTemporaryLogin`, `renewTemporaryLogin`, `revokeTemporaryLogins`, `listTemporaryLogins`, plus automatic self-renewal & `onLoginExpiring` on `QueueWorker`, `WorkflowWorker`, and `FlowPushSubscription` (`ferricstore2` 0.2.17+). |

## Queue API

| Python SDK Surface | Java Status | Notes |
| --- | --- | --- |
| `QueueClient.queue` | Done | `new QueueClient(client).queue(...)`. |
| `Queue.enqueue`, `enqueue_many` | Done | `enqueue`, `enqueueMany`. |
| Worker `run_once` | Done | `QueueWorker.runOnce` with `batchSize`, `concurrency`, Java 21 virtual threads, or a custom `ExecutorService`. |
| Reusable worker session | Done | `QueueWorker.openSession` reuses owned or borrowed execution resources across application-controlled polls. |
| Lease renewal, waiting claims | Done | `leaseMs`, `leaseRenewal` and `blockMs` on `QueueWorker` and `WorkflowWorker`. |
| Worker `run`, start/stop/join/stats | Partial | Java exposes reusable synchronous sessions; scheduling loops and service lifecycle remain application-owned. |
| Worker `drain` | Done | `QueueWorkerSession.drain`, `WorkflowWorkerSession.drain`. |
| Exception policy retry/fail/raise | Partial | Java retries handler exceptions by default. |
| Partition & state preference | Done | `preferPartitions` (`ferricstore2` 0.2.12+), `preferStates` (`ferricstore2` 0.2.18+), and `preferWindowMs` on `QueueWorker`, `WorkflowWorker`, `ClaimDueOptions`, `CompleteAndClaimOptions`, and `PushSubscriptionOptions`. |

## Workflow API

| Python SDK Surface | Java Status | Notes |
| --- | --- | --- |
| `WorkflowClient.workflow` | Done | Explicit state-machine workflow builder. |
| `Workflow.start` | Done | `Workflow.start`; use `client.createMany` for bulk starts. |
| `state(...)` registration | Done | `workflow.state(name, handler)`. |
| Outcomes `transition`, `complete`, `retry`, `release`, `fail` | Done | `Outcomes.*`. |
| `WorkflowContext.flow.*` helper object | Partial | Java exposes `ctx.client()` plus current job data. |
| Lazy value refs | Done | `ctx.value`. |
| Spawn children / fanout | Done | `client.spawnChildren`; handlers return `Outcomes.waitForChildren`. |
| Child results / fan-in | Done | `client.childResults`, `ctx.childResults`. |
| Class/decorator workflow style | Raw | Java intentionally starts with registration instead of annotation/proxy instrumentation. |
| Spring Statemachine graph validation | Done | Optional `ferricstore-spring-statemachine` adapter; `ferricstore2` remains persistence. |
| Batch apply optimization | Partial | Low-level many commands exist; worker uniform batching is not automatic yet. |
| Reusable worker session | Done | `WorkflowWorker.openSession` preserves executor resources across application-controlled polls. |
| Worker lifecycle start/stop/join/stats | Partial | Java exposes reusable synchronous sessions; scheduling loops and service lifecycle remain application-owned. |

## Main Remaining Gaps

- Rich worker lifecycle and partition scheduler parity with Python.
- Producer backpressure/autobatch parity.
