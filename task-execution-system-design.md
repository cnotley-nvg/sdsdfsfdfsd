# Design: Task Execution System

## Overview

A unified, AWS-native task execution system for running scheduled and event-driven background tasks. Built on **Amazon EventBridge Scheduler**, **Amazon SQS**, **AWS Fargate (ECS Service)**, and **PostgreSQL** for execution status tracking.

SQS is the queue, EventBridge is the cron, a continuously running ECS Fargate Service polls SQS, **PostgreSQL** (`task_execution_log` table) is the execution status log, CloudWatch is the metrics store. Domain data (e.g. which buildings have been synced) remains in PostgreSQL.

---

## Requirements

### Task Types

| Task Type                      | Category     | Status      | Description                                                                                      |
| ------------------------------ | ------------ | ----------- | ------------------------------------------------------------------------------------------------ |
| `TEMPLATE_ZIP`                 | Event-driven | Implemented | Packages template files into a ZIP archive and uploads to S3                                     |
| `KIT_MERGER`                   | Event-driven | Implemented | Merges kit standard PDFs into a single output PDF and uploads to S3                              |
| `DETECT_NEW_STANDARD_VERSIONS` | Cron (daily) | Planned     | Scans standard versions paginated and marks those whose ACC file has moved to the archive folder |
| `CLEANUP_EXECUTION_LOG`        | Cron (daily) | Planned     | Purges expired rows from `task_execution_log` where `expires_at < now()`                         |

### Functional Requirements

1. **Partial execution** — paginated tasks (e.g. `DETECT_NEW_STANDARD_VERSIONS`) must support cursor-based continuation across multiple executions
2. **Execution status tracking** — every task execution must be logged with status, input, duration, and error details for debugging
3. **Retry with DLQ** — failed tasks must be retried automatically (up to 3 attempts) before routing to a dead-letter queue for manual inspection
4. **Observability** — task duration, success/failure rates, queue depth, and DLQ alerts via CloudWatch metrics, dashboards, and alarms

### Design Principles

1. **Single unified system** — one executor, one queue, one deployment unit for all task types
2. **Minimal compute** — an always-on ECS Service polls SQS; no database-as-queue polling, no custom orchestration
3. **No database-as-queue** — SQS is the queue, not a PostgreSQL table with polling
4. **Infrastructure-as-code scheduling** — cron schedules defined as EventBridge Scheduler rules in CDK, not as database rows or GraphQL mutations
5. **Standard retry semantics** — SQS visibility timeout + redrive policy, not custom retry counters
6. **CloudWatch for metrics** — no custom metrics tables in PostgreSQL; CloudWatch provides retention, aggregation, dashboards, and alarms natively
7. **No GraphQL CRUD for scheduling** — task scheduling is infrastructure config, not product API surface

---

## Architecture

All 4 task types are processed by a continuously running ECS Fargate Service (`desiredCount: 2`) that long-polls an SQS Standard queue. Two instances provide crash resilience (one instance can fail without blocking all task types) and parallelism (independent events — e.g., independent templates/kits — are processed concurrently). Messages from the Standard queue may be delivered in any order across consumers. Cron schedules are defined as **EventBridge Scheduler** rules that publish to SQS. Event-driven tasks are published to SQS by EventBridge Rules. Partial execution state is carried in the SQS message body — when a task needs to continue (e.g. pagination), the executor publishes a new SQS message with the handler-provided `nextInput` before moving to the next message. Execution status is tracked in **PostgreSQL** (`task_execution_log` table) as an append-only log.

```mermaid
graph TB
    subgraph Cron ["Cron Triggers (EventBridge Scheduler)"]
        EB1[DETECT_NEW_STANDARD_VERSIONS<br/>every 24 hours]
        EB2[CLEANUP_EXECUTION_LOG<br/>daily 02:00 UTC]
    end

    subgraph Event ["Event Triggers (EventBridge Rules)"]
        EV1[template.created event]
        EV2[kit.finalized event]
    end

    subgraph Queue ["SQS"]
        Q[Task Queue<br/>mosaic-tasks]
        DLQ[Dead Letter Queue<br/>mosaic-tasks-dlq]
        Q -->|maxReceiveCount=3| DLQ
    end

    subgraph Compute ["Fargate"]
        ECS[ECS Service desiredCount: 2<br/>apps/task-executor]
    end

    subgraph Status ["Execution Log"]
        PG_LOG[(PostgreSQL<br/>task_execution_log<br/>same RDS instance)]
    end

    subgraph Observe ["Observability"]
        CW[CloudWatch Metrics<br/>+ Dashboards + Alarms]
    end

    subgraph DB ["Domain Data"]
        PG[(PostgreSQL<br/>domain data only<br/>same RDS instance)]
    end

    EB1 & EB2 --> Q
    EV1 & EV2 --> Q
    Q -->|long-poll receiveMessage| ECS
    ECS -->|continuation re-enqueue| Q
    ECS -->|status writes| PG_LOG
    ECS --> CW
    ECS --> PG
```

---

## Component Design

### 3.1 SQS Message Schema

Every task message has a uniform envelope:

```json
{
  "taskType": "DETECT_NEW_STANDARD_VERSIONS",
  "continuationIndex": 0,
  "input": {
    "cursor": null,
    "pageSize": 50,
    "pagesProcessed": 0,
    "standardsChecked": 0,
    "archivedDetected": 0
  }
}
```

Notes on this initial-message example:

- `chainId` is omitted — the executor generates it on first receipt.
- `scheduledAt` is omitted for cron tasks — the executor sets it to `startedAt` on first receipt. Event-driven tasks include it at publish time.
- Any progress counters (`pagesProcessed`, `standardsChecked`, `archivedDetected`) live inside `input` — handlers carry them forward on each CONTINUE.

A **continuation message** (published by the executor after a CONTINUE result) includes all fields, since `chainId` and `scheduledAt` have been assigned by the executor on the first step:

```json
{
  "taskType": "DETECT_NEW_STANDARD_VERSIONS",
  "chainId": "a7f3d1e0-8c42-4b9f-9a1e-2b3c4d5e6f70",
  "continuationIndex": 12,
  "input": {
    "cursor": "page-12-token",
    "pageSize": 50,
    "pagesProcessed": 12,
    "standardsChecked": 600,
    "archivedDetected": 3
  },
  "scheduledAt": "2026-03-24T00:00:03.142Z"
}
```

| Field               | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `taskType`          | Identifies the handler to invoke                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `chainId`           | Correlation ID tying all continuation steps and retries of one logical run. Generated on first message (by executor on first receipt if absent). Every continuation inherits the same `chainId`                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `continuationIndex` | Logical step number within the chain. Incremented on every CONTINUE. Distinct from SQS `ApproximateReceiveCount` which tracks delivery retries for a single message                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `input`             | Task-specific parameters; may include pagination cursor, page size, and any accumulated progress counters the handler needs to carry across continuation steps                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `scheduledAt`       | ISO timestamp indicating when the chain started. For event-driven tasks, set by the backend at publish time. For cron tasks, omitted in the initial message — the executor sets it to `startedAt` on first receipt, so it reflects when the executor picked up the chain, not when EventBridge fired. This is an intentional simplification: the difference between EventBridge firing and executor pickup is typically < 1s; if precise EventBridge fire time is needed later, include `<aws.scheduler.scheduled-time>` (an EventBridge Scheduler context attribute) in the initial message payload. Preserved in all continuation messages. |

### 3.2 SQS Queue Configuration

```
Queue type:              Standard
Visibility timeout:      5 minutes (initial; extended by executor heartbeat every 4 minutes while processing)
Message retention:       4 days
Receive wait time:       20 seconds (long polling)
Max receive count:       3  ->  then route to DLQ
Max message size:        256 KB (SQS limit; continuation messages carry forward
                         the original input via spread — monitor body size for
                         tasks with large inputs or growing progress counters)
DelaySeconds:            0-900s (native, per-message; used for deferred
                         continuations up to 15 minutes — see Deferred Continuation)
```

**No queue-level or application-level dedup**: Standard SQS does not deduplicate messages, and the executor does not add its own dedup layer. If the executor crashes between publishing a continuation message and deleting the original, both the original (redelivered after visibility timeout) and the continuation exist in the queue — both get processed. Correctness is maintained by handler idempotency (conditional UPDATE, upsert, or S3 overwrite), which is required for multiple other reasons anyway (at-least-once cron triggers, concurrent event-driven deliveries, SQS redelivery on Fargate crash). A duplicate produces a spurious `task_execution_log` row and a wasted handler execution, but no data corruption. See "Handler Idempotency Requirement" for the full contract.

**Concurrency**: The executor runs with `desiredCount: 2` for resilience and throughput. Standard SQS may deliver messages to different consumers in any order. Continuation chains enforce ordering by publication causality — page N+1 cannot be published until page N completes. Cron tasks enforce non-overlap via the handler-level in-progress guard (see "Edge case — cron trigger during active chain" below). Event-driven tasks (KIT_MERGER, TEMPLATE_ZIP) accept occasional concurrent processing of the same entity as a tradeoff for simplicity; see "Why no entity-level locks" under Retry and Error Handling.

**Edge case — cron trigger during active chain**: If a `DETECT_NEW_STANDARD_VERSIONS` pagination chain is still in progress when the next 24-hour cron trigger fires, the new trigger is delivered to an executor instance (no queue-level serialization in Standard SQS). The handler's in-progress guard (below) detects the active chain via `task_execution_log` and skips the trigger by returning `COMPLETE` immediately. This is the desired behavior — overlapping scans would cause redundant ACC API calls and potentially conflicting updates. The guard query filters by `task_type` to avoid false positives from other running tasks. **Critically**, the check must include a staleness threshold — a `STARTED` record left by an OOM-killed container is never updated to `FAILED`, and would otherwise block all future cron triggers silently for up to 90 days (TTL):

```typescript
// Called inside the cron handler (e.g., DetectNewStandardVersionsHandler.handle()).
// taskTimeoutMs is the handler's own timeout, passed via constructor or config.
const isStaleStarted = (item: { startedAt: string }, taskTimeoutMs: number) => {
  const ageMs = Date.now() - new Date(item.startedAt).getTime();
  return ageMs > taskTimeoutMs * 2; // 2x timeout = stale
};

// Usage inside the cron handler:
const running = await statusLog.findFirst({
  where: { taskType: 'DETECT_NEW_STANDARD_VERSIONS', status: 'STARTED' },
  orderBy: { startedAt: 'desc' },
});
if (running && !isStaleStarted(running, this.timeout)) {
  // Active chain in progress — skip this trigger.
  return { status: 'COMPLETE' };
}
// Either no STARTED row, or the existing one is a zombie — proceed.
// The zombie row is left in place; the ZombieStartedRecord alarm catches it,
// and the 90-day TTL eventually purges it. A new STARTED row is written by
// the executor framework below.
```

With `desiredCount: 2`, two executor instances could in principle both run this check concurrently for the same cron task. If both pass the staleness check before either inserts its STARTED row, both chains would start. In practice this is extremely rare because (1) duplicate cron triggers are themselves rare (EventBridge at-least-once duplicates are uncommon), and (2) both chains would immediately converge: each writes its own STARTED row and processes the first page independently — the resulting log reflects two attempts but no data corruption (handler idempotency + conditional UPDATE semantics in DETECT_NEW_STANDARD_VERSIONS make the work safe to duplicate). We accept this very-rare duplicate execution rather than add a distributed lock.

Add a CloudWatch alarm: `ZombieStartedRecord` — fires when any `status=STARTED` record in `task_execution_log` has `started_at` older than 2× the task timeout. This catches OOM kills before they silently block the system for days. Additionally, the executor should register a `process.on('SIGTERM', ...)` handler to attempt a best-effort `FAILED` write when ECS sends SIGTERM (during deployments, scaling, or OOM). The handler has a deadline (shorter than `stopTimeout`) to complete — if it exceeds the deadline, the process is SIGKILL-ed and the in-flight message becomes visible for SQS retry.

### 3.3 EventBridge Scheduler Rules (Cron)

| Schedule Name                  | Task Type                      | Expression          | Notes                         |
| ------------------------------ | ------------------------------ | ------------------- | ----------------------------- |
| `detect-new-standard-versions` | `DETECT_NEW_STANDARD_VERSIONS` | `rate(24 hours)`    | Planned — not yet implemented |
| `cleanup-execution-log`        | `CLEANUP_EXECUTION_LOG`        | `cron(0 2 * * ? *)` | Daily at 02:00 UTC            |

### 3.4 EventBridge Rules (Event-Driven)

| Rule Name                 | Source Event       | Task Type      |
| ------------------------- | ------------------ | -------------- |
| `template-created-to-zip` | `template.created` | `TEMPLATE_ZIP` |
| `kit-finalized-to-merger` | `kit.finalized`    | `KIT_MERGER`   |

### 3.5 ECS Fargate Service

The executor runs as an always-on ECS Fargate Service (`desiredCount: 2`) that long-polls an SQS Standard queue. Two instances provide crash resilience — if one instance fails, the other continues processing — and parallelism — independent events are processed concurrently. The executor owns the full SQS message lifecycle — receive, process, extend visibility timeout, delete.

The alternatives considered were:

| Option                       | Pros                                                                                                                 | Cons                                                                                                                                                           | Verdict      |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| **ECS Service long-polling** | **Executor owns full message lifecycle; sub-second latency; well-understood pattern; can extend visibility timeout** | **Always-on cost (~$7/mo for 2 × 0.25 vCPU)**                                                                                                                  | **Selected** |
| EventBridge Pipes            | No long-running process, native SQS-to-ECS integration                                                               | Executor cannot own message lifecycle; `<$.body>` input transform unverified in container overrides; no visibility timeout extension; no receipt handle access | Rejected     |
| Lambda dispatcher            | Familiar pattern, flexible                                                                                           | Extra Lambda to maintain, cold starts, 15-min timeout limit                                                                                                    | Rejected     |

```mermaid
graph LR
    SQS[SQS Standard Queue] -->|long-poll receiveMessage| ECS[ECS Service<br/>desiredCount: 2]
    ECS -->|deleteMessage on success| SQS
    ECS -.->|changeMessageVisibility<br/>heartbeat every 4 min| SQS
```

Service configuration:

- **desiredCount**: 2 (two instances for crash resilience and parallelism; Standard SQS may deliver messages to different consumers in any order — ordering within a continuation chain is enforced by publication causality, not by the queue)
- **Polling**: `sqs.receiveMessage` with `WaitTimeSeconds: 20` (long polling), `MaxNumberOfMessages: 1`
- **Visibility timeout heartbeat**: Initial visibility timeout is 5 minutes. While processing a message, the executor extends visibility every 4 minutes via `sqs.changeMessageVisibility`. If the executor crashes, the heartbeat stops and the message becomes visible after the last-extended timeout (5 minutes) — enabling faster failure recovery than a naive fixed-timeout approach where visibility is set once to the task's maximum duration.
- **Message deletion**: Explicit `sqs.deleteMessage` after successful processing. On failure, the message is NOT deleted — visibility timeout expires and SQS redelivers.
- **Message ordering**: SQS Standard queue delivers messages in arbitrary order across consumers. Continuation chains self-order by publication causality (the executor publishes page N+1 only after processing page N). Cron tasks use the in-progress guard (`task_execution_log` query) to prevent overlapping chains. Event-driven tasks (KIT_MERGER, TEMPLATE_ZIP) rely on handler idempotency to tolerate duplicate or out-of-order deliveries.
- **Graceful shutdown**: On SIGTERM (ECS deployments, scaling), the executor stops accepting new messages, waits for the current message to finish (with a deadline shorter than ECS `stopTimeout`), then exits. The heartbeat continues during the drain period. If the deadline expires, the executor exits and the message becomes visible for SQS retry.
- **Remote task cleanup on SIGTERM**: During graceful shutdown, if the current message is being processed by a `RemoteTaskHandler`, the executor continues the heartbeat and waits for the remote task to complete (up to the shutdown deadline). If the deadline expires before the remote task finishes, the executor does NOT call `ecs.stopTask` — the remote task continues running independently. When the heartbeat stops and the SQS message becomes visible, SQS redelivers the message. The new executor instance detects the still-running remote task via the `startedBy` duplicate check and resumes polling it instead of launching a duplicate.
- **Cost**: ~$7/month for 2 × 0.25 vCPU / 0.5 GB ARM64 Fargate. Negligible at current volume.

> **Crash isolation**: With 2 instances, an OOM in one executor only blocks messages currently assigned to that instance — the other instance continues processing other message groups. ECS replaces the failed task automatically (~30 seconds). This is a significant improvement over `desiredCount: 1` where an OOM blocked all task types.

> **Parallelism**: With 2 instances, independent events (e.g., `kit-k1` and `kit-k2`) are processed in parallel by different instances. Standard SQS does not serialize messages; if the same kit happens to have two concurrent events (e.g., rapid edits), both may be processed in parallel by different instances — see "Why no entity-level locks" under Retry and Error Handling.

> **Future optimization — scale to zero**: If cost becomes a concern, the ECS Service can be scaled to 0 during idle periods using a CloudWatch alarm on `ApproximateNumberOfMessagesVisible` and an ECS scaling policy. When the queue is empty for N minutes, scale to 0. When a message arrives, the alarm triggers scale to 2. Latency increases by ~30-60 seconds (Fargate task startup) during cold starts. Not recommended at current volume.

### 3.6 Task Executor (Poll Loop)

A single container image (`apps/task-executor/`) handles all task types. The executor runs a continuous poll loop:

1. Calls `sqs.receiveMessage` with `WaitTimeSeconds: 20` (long polling)
2. If no message received, loops back to step 1
3. Starts a visibility timeout heartbeat (`sqs.changeMessageVisibility` every 4 minutes)
4. Parses the SQS message envelope
5. Generates `chainId` if absent (first message in a chain)
6. Writes `STARTED` status to the execution log (`task_execution_log`)
7. Routes to the appropriate handler based on `taskType`
8. Executes the handler with a hard timeout (`taskTimeout` per task type, enforced via `AbortController` + `setTimeout`). If the handler exceeds the timeout, the executor writes `FAILED` (timeout) to the execution log — the heartbeat stops and the message becomes visible for SQS retry after the last-extended visibility timeout.
9. Based on result:
   - **COMPLETE**: writes `COMPLETED` to execution log, calls `sqs.deleteMessage`, continues polling
   - **CONTINUE**: publishes continuation message to SQS with incremented `continuationIndex`, writes `CONTINUED` to execution log, calls `sqs.deleteMessage` on the original message, continues polling
10. On unhandled error: writes `FAILED` to execution log, does NOT delete the message (visibility timeout expires, SQS redelivers up to `maxReceiveCount`, then routes to DLQ), continues polling
11. On SIGTERM: stops accepting new messages, waits for current message to finish (with deadline), exits

```mermaid
flowchart TD
    START([Service starts]) --> POLL[sqs.receiveMessage<br/>WaitTimeSeconds: 20]
    POLL --> MSG{Message received?}
    MSG -->|No| SHUT1{Shutting down?}
    SHUT1 -->|No| POLL
    SHUT1 -->|Yes| EXIT0([exit 0])
    MSG -->|Yes| HB[Start visibility heartbeat<br/>changeMessageVisibility every 4 min]
    HB --> PARSE[Parse SQS message body]
    PARSE --> CHAIN{chainId present?}
    CHAIN -->|No| GEN[Generate chainId]
    CHAIN -->|Yes| LOG
    GEN --> LOG[Write STARTED to task_execution_log]
    LOG --> ROUTE[Route to handler by taskType]
    ROUTE --> EXEC[Execute handler with taskTimeout]
    EXEC --> TIMEOUT{Timed out?}
    TIMEOUT -->|Yes| WFAIL
    TIMEOUT -->|No| RESULT{Handler result?}

    RESULT -->|COMPLETE| WC[Write COMPLETED to task_execution_log]
    WC --> DEL1[sqs.deleteMessage]
    DEL1 --> STOPHB1[Stop heartbeat]
    STOPHB1 --> POLL

    RESULT -->|CONTINUE| PUB[Publish continuation to SQS<br/>continuationIndex + 1]
    PUB --> WCONT[Write CONTINUED to task_execution_log]
    WCONT --> DEL2[sqs.deleteMessage original]
    DEL2 --> STOPHB2[Stop heartbeat]
    STOPHB2 --> POLL

    EXEC -->|Unhandled error| WFAIL[Write FAILED to task_execution_log]
    WFAIL --> STOPHB3[Stop heartbeat<br/>message becomes visible after timeout]
    STOPHB3 --> POLL
```

ECS task definition:

- `cpu: 256`, `memory: 512` (0.25 vCPU / 0.5 GB — sufficient for sequential message processing)
- IAM task role with permissions for SQS (ReceiveMessage, DeleteMessage, ChangeMessageVisibility, SendMessage, GetQueueAttributes), CloudWatch, S3, Secrets Manager (RDS credentials)
- VPC: private subnets with NAT gateway
- Required network paths from executor subnets:
  - **RDS (PostgreSQL)** — domain data reads/writes (security group rule)
  - **SQS, CloudWatch, S3, Secrets Manager** — AWS service endpoints (VPC endpoints or NAT gateway)
  - **Autodesk ACC API** (external HTTPS) — NAT gateway
  - **Backend GraphQL API** — `KIT_MERGER` calls the backend to fetch kit data and standard download URLs
- No persistent storage required
- **Health check**: HTTP endpoint on a separate port. Returns 200 if the poll loop is running and the last successful poll was within 5 minutes. Returns 503 if shutting down or poll loop is stuck. ECS uses this to detect and restart stuck executors.
- **ECS `stopTimeout`**: Set to 30 seconds (ECS default). On SIGTERM, the executor waits up to 25 seconds for the current message to finish. If the message cannot complete within the deadline, the executor exits and the message becomes visible for SQS retry after the last-extended visibility timeout. This keeps deployment speed reasonable — rolling updates complete within 30 seconds per task.

### 3.7 Remote Task Adapter

Some task types — particularly agentic tasks involving AI agents and MCP servers — require their own isolated compute environment. The **Remote Task Adapter** allows the executor to launch a task in a separate Fargate container while maintaining the same `TaskHandler` interface.

#### Adapter Pattern

The handler interface is unchanged. Two adapter implementations exist:

```typescript
// Local: runs handler logic in-process (default for all current tasks)
class LocalHandler implements TaskHandler { ... }

// Remote: launches a Fargate task, polls for completion, reads result from S3
class RemoteTaskHandler implements TaskHandler {
  readonly timeout: number;

  constructor(private config: {
    taskDefinition: string;
    // `taskDefinition` accepts either an ECS task definition family name (e.g., `agentic-review-task`)
    // or a full ARN (`arn:aws:ecs:region:account:task-definition/agentic-review-task:3`).
    // Using the family name always launches the latest ACTIVE revision. Use a full ARN to pin to a specific revision.
    cluster: string;
    resultBucket: string;
    taskTimeout: number;
  }) {
    this.timeout = config.taskTimeout; // Satisfies TaskHandler.timeout
  }

  async handle(input, ctx): Promise<TaskResult> {
    // 1. Check for already-running task (crash recovery)
    // 2. Launch Fargate task with input (which carries any accumulated progress state)
    // 3. Poll ecs.describeTasks every 15s (heartbeat keeps SQS message alive)
    // 4. On task STOPPED: read TaskResult from S3
    // Note: We do NOT call s3.deleteObject after reading the result file.
    // S3 lifecycle policy (7-day expiry) handles all cleanup — this avoids
    // adding a failure mode to the success path and keeps the executor simple.
    // 5. On timeout: call ecs.stopTask, return FAILED
  }
}
```

The executor's handler registry determines which adapter each task type uses:

```typescript
// Local tasks — timeout is set on each handler (single source of truth)
registry.set('TEMPLATE_ZIP', new TemplateZipHandler({ timeout: 13 * 60_000 }));
registry.set('KIT_MERGER', new KitMergerHandler({ timeout: 13 * 60_000 }));
registry.set(
  'DETECT_NEW_STANDARD_VERSIONS',
  new DetectNewStandardVersionsHandler({ timeout: 10 * 60_000 })
); // Planned
registry.set('CLEANUP_EXECUTION_LOG', new CleanupExecutionLogHandler({ timeout: 5 * 60_000 })); // Planned

// Remote tasks (agentic)
// Example remote task registration — illustrative, not a real task type yet
registry.set(
  'AGENTIC_REVIEW',
  new RemoteTaskHandler({
    taskDefinition: 'agentic-review-task',
    cluster: 'task-executor-cluster',
    resultBucket: 'mosaic-task-results',
    taskTimeout: 30 * 60_000, // 30 minutes
  })
);
```

The executor's poll loop, heartbeat, status logging, message deletion, and continuation publishing are identical for both adapters.

#### Result Communication (S3)

The remote container writes its result to a deterministic S3 path before exiting:

```
s3://{resultBucket}/task-results/{chainId}/{continuationIndex}.json
```

Result file format — the same `TaskResult` type used by local handlers, with optional cost metadata:

```json
{
  "resultVersion": 1,
  "status": "CONTINUE",
  "nextInput": { "cursor": "page-5", "pageSize": 10, "documentsProcessed": 40 },
  "cost": {
    "llmInputTokens": 15000,
    "llmOutputTokens": 3000,
    "llmCostUsd": 0.045
  }
}
```

`resultVersion` enables forward-compatible schema evolution. The executor checks the version and applies appropriate parsing logic.

The executor reads this file after the remote task stops:

- **File exists, valid JSON**: use the `TaskResult` as-is
- **File missing or malformed**: treat as FAILED (remote task crashed before writing result)
- **Exit code non-zero but file exists**: use the file (task managed to write result before crashing)
- **S3 unreachable (transient error)**: If the executor cannot read the S3 result file due to a transient S3 error (throttling, network timeout), it does NOT delete the SQS message. The message becomes visible after the visibility timeout and SQS retries. The result file remains in S3 for the next attempt.

Result files are cleaned up by S3 lifecycle policy (delete after 7 days). The executor does NOT explicitly delete result files — the lifecycle policy handles all cleanup, including orphaned files from executor crashes. This simplifies the executor code and avoids a failure mode where `s3.deleteObject` fails after a successful read.

#### Remote Task Input

The executor passes input to the remote container via environment variables on `ecs.runTask`:

| Env Var              | Value                                                                                                                                                        |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TASK_TYPE`          | Task type string                                                                                                                                             |
| `CHAIN_ID`           | Chain correlation ID                                                                                                                                         |
| `CONTINUATION_INDEX` | Current step number                                                                                                                                          |
| `TASK_INPUT`         | JSON-stringified input (omitted if input > 8 KB — see `TASK_INPUT_S3`). Includes any accumulated progress counters the handler carries across continuations. |
| `TASK_INPUT_S3`      | S3 path (`s3://{resultBucket}/task-input/...`) when input > 8 KB; mutually exclusive with `TASK_INPUT`                                                       |
| `RESULT_BUCKET`      | S3 bucket for result file                                                                                                                                    |
| `TASK_TIMEOUT_MS`    | Timeout in milliseconds                                                                                                                                      |

For large inputs that exceed the 8 KB ECS environment variable limit, the executor writes input to `s3://{resultBucket}/task-input/{chainId}/{continuationIndex}.json` and passes only the S3 path as `TASK_INPUT_S3`.

#### Two-Layer Timeout

Remote tasks enforce timeout at two levels:

1. **Inner (cooperative)**: The remote container reads `TASK_TIMEOUT_MS` and sets its own `AbortController` + `setTimeout`. On timeout, it writes a FAILED result to S3 and exits.
2. **Outer (forceful)**: The executor calls `ecs.stopTask` after `taskTimeout + 60s` buffer. This catches cases where the remote container hangs and ignores its own timeout.

The executor's heartbeat keeps the SQS message invisible during the entire remote execution — the heartbeat interval (4 minutes) is independent of the remote task's duration.

**Signal propagation**: The executor's `AbortController` signal is passed to the handler via `ctx.signal`. The `RemoteTaskHandler`'s polling loop must check `ctx.signal.aborted` on each iteration. When the signal fires, the handler calls `ecs.stopTask` to terminate the remote container, waits briefly for the task to stop, reads any partial S3 result, and throws a timeout error. This ensures the abandoned `Promise.race` loser doesn't continue polling `describeTasks` in the background.

#### Crash Recovery: Duplicate Task Check

If the executor crashes and restarts, SQS redelivers the message. Before launching a new remote task, the `RemoteTaskHandler` checks for an already-running task:

1. Call `ecs.listTasks` with `startedBy` filter matching the truncated key (see below)
2. If a matching task is RUNNING: resume polling it instead of launching a new one
3. If no matching task: launch a new one

This prevents duplicate remote task launches on executor restart. Note: `startedBy` is limited to 36 characters by the ECS API. A UUID chainId (36 chars) + `-` + continuationIndex exceeds this. The solution: strip hyphens from the UUID (32 hex chars) + `-` + zero-padded 3-digit index = 36 chars. Tags are set on `ecs.runTask`:

```typescript
// startedBy is limited to 36 chars by ECS API.
// UUID without hyphens (32) + '-' (1) + zero-padded index (3) = 36.
const startedByKey = `${chainId.replace(/-/g, '')}-${String(continuationIndex).padStart(3, '0')}`;

await ecs.runTask({
  taskDefinition: config.taskDefinition,
  cluster: config.cluster,
  launchType: 'FARGATE',
  startedBy: startedByKey, // Used for duplicate task detection (max 36 chars)
  tags: [
    { key: 'chainId', value: chainId },
    { key: 'continuationIndex', value: String(continuationIndex) },
    { key: 'taskType', value: message.taskType },
  ],
  overrides: {
    containerOverrides: [
      {
        name: 'agent',
        environment: [
          { name: 'TASK_TYPE', value: message.taskType },
          { name: 'CHAIN_ID', value: chainId },
          { name: 'CONTINUATION_INDEX', value: String(continuationIndex) },
          { name: 'TASK_INPUT', value: JSON.stringify(input) },
          { name: 'RESULT_BUCKET', value: config.resultBucket },
          { name: 'TASK_TIMEOUT_MS', value: String(config.taskTimeout) },
        ],
      },
    ],
  },
  networkConfiguration: {
    awsvpcConfiguration: {
      subnets: process.env.REMOTE_TASK_SUBNETS!.split(','),
      securityGroups: process.env.REMOTE_TASK_SECURITY_GROUPS!.split(','),
      assignPublicIp: 'DISABLED', // Private subnets + NAT gateway for egress
    },
  },
});
```

#### Agentic Task Container (MCP Server Deployment)

MCP servers communicate with the agent via one of two transports, and the transport determines the deployment shape. Two options are supported — they can coexist within a single task (hybrid):

- **Option A — Child processes (stdio transport)**: the agent spawns MCP servers as child processes and communicates via stdin/stdout pipes. Matches the MCP protocol default; the primary implementation method.
- **Option B — Sidecar containers (HTTP/SSE/WebSocket transport)**: MCP servers run as separate containers in the same Fargate task and expose a network endpoint on `localhost`. Used when an MCP server supports a network transport and benefits from container-level isolation.

```mermaid
graph TB
    subgraph OptionA ["Option A: Child Processes (stdio transport) — primary"]
        subgraph TaskA ["Fargate Task (single container)"]
            AgentA[Agent Process]
            MCPa1[MCP Server 1<br/>child process]
            MCPa2[MCP Server 2<br/>child process]
            AgentA -.->|stdin/stdout pipes| MCPa1
            AgentA -.->|stdin/stdout pipes| MCPa2
        end
        AgentA -->|Write result| S3a[(S3 Result File)]
    end

    subgraph OptionB ["Option B: Sidecar Containers (HTTP/network transport)"]
        subgraph TaskB ["Fargate Task (multi-container)"]
            AgentB[Agent Container<br/>essential: true]
            MCPb1[MCP Server 1<br/>essential: false<br/>separate image]
            MCPb2[MCP Server 2<br/>essential: false<br/>separate image]
            AgentB -->|localhost:3001 HTTP| MCPb1
            AgentB -->|localhost:3002 HTTP| MCPb2
        end
        AgentB -->|Write result| S3b[(S3 Result File)]
    end
```

**Option A — Child processes (stdio transport):**

- Used when the MCP server only supports the stdio transport (the MCP protocol default — many MCP servers are stdio-only). This is the primary implementation method.
- The agent spawns each MCP server as a child process via `child_process.spawn()` and communicates over stdin/stdout pipes.
- Single Fargate container — all MCP server runtimes must be installed in the agent's image (e.g., Node.js + Python in the same image if mixing runtimes).
- Shared resource limits — the agent and all MCP child processes share one container's CPU/memory budget.
- Shared CloudWatch log stream — MCP servers' stdout/stderr are interleaved with agent logs unless the agent explicitly routes them to separate log streams.
- Crash handling: the agent detects child process exit (`exit` event), optionally restarts with backoff; if unrecoverable, writes FAILED to S3 and exits.
- No per-MCP crash isolation — OOM in one MCP server kills the whole container, and SQS retries the message.

**Option B — Sidecar containers (HTTP/network transport):**

- Used when the MCP server supports a network transport (HTTP, SSE, or WebSocket) and benefits from container-level isolation.
- Containers share the task's network namespace — the agent connects via `localhost:{port}`.
- Each MCP server is a separate Docker image, potentially with a different runtime (e.g., Python MCP server + Node.js agent). Independent release cycles.
- Independent resource limits per container (separate CPU/memory budgets).
- Separate CloudWatch log stream per container.
- Crash handling: agent-side retry with backoff; if the MCP server doesn't recover, the agent writes FAILED to S3 and exits. Alternatively, mark MCP containers `essential: true` so ECS stops the entire task on sidecar crash (SQS then retries).
- When the agent exits, ECS stops the entire task (including sidecars).

**Hybrid**: If a task uses some HTTP-transport MCP servers and some stdio-only ones, both patterns coexist in a single Fargate task — the HTTP ones run as sidecars, the stdio ones run as child processes within the agent container.

#### When to Use Remote vs Local

| Criteria                                   | Remote | Local |
| ------------------------------------------ | ------ | ----- |
| Needs own runtime (agent SDK, MCP servers) | Yes    | —     |
| Memory/CPU > executor's 0.25 vCPU / 0.5 GB | Yes    | —     |
| Unpredictable resource usage               | Yes    | —     |
| Crash isolation required                   | Yes    | —     |
| MCP server dependencies (stdio or sidecar) | Yes    | —     |
| Lightweight, predictable, same codebase    | —      | Yes   |
| Duration < 5 minutes typically             | —      | Yes   |

Current 4 tasks: all Local. Agentic tasks: always Remote. Existing tasks (KIT_MERGER, TEMPLATE_ZIP) can be moved to Remote later by changing the handler registry — a one-line configuration change, no executor code changes.

#### Container Images

Remote tasks that share the executor's codebase use the same monolithic Docker image with a different command override. The project builds a single "swiss army knife" image containing all services and shared packages — different services are launched by overriding the container command at runtime.

| Scenario                            | Image                                            | Command                                         |
| ----------------------------------- | ------------------------------------------------ | ----------------------------------------------- |
| Executor service                    | Monolithic image                                 | `node apps/task-executor/dist/index.js`         |
| Remote task (same codebase)         | Monolithic image (MCP stdio runtimes bundled in) | `node apps/task-executor/dist/remote-runner.js` |
| MCP server sidecar (HTTP transport) | Separate image per MCP server                    | MCP server's own entry point                    |
| Remote task (different runtime)     | Per-task-type image                              | Task-specific entry point                       |

The `remote-runner.js` entry point is a thin wrapper (~40 lines) that reads env vars (`TASK_TYPE`, `TASK_INPUT`, `CHAIN_ID`, etc.), imports the handler from the same registry as the executor, runs it with an `AbortController` timeout, writes the `TaskResult` to S3, and exits. It shares all handler code and shared packages with the executor — no duplication.

MCP server images depend on the transport option (see "Agentic Task Container (MCP Server Deployment)"). **Sidecar (HTTP-transport) MCP servers** use separate images from day one — different runtimes (potentially Python), different dependency trees, different release cycles. Use upstream published images where available; build custom MCP server images in separate repos. **Child-process (stdio-transport) MCP servers** are bundled into the agent's monolithic image — their runtimes and dependencies must be installed there, and they're launched via `child_process.spawn()` at task startup.

The executor references remote tasks by ECS task definition family name only (e.g., `agentic-review-task`). It does not know or care which container image the task definition uses. CDK (in the separate infrastructure project) defines the task definitions and specifies image URIs by ECR repository + tag. When agentic tasks require runtimes not in the monolithic image (Python, Go), split into per-task-type images — no executor code changes needed.

#### Cost Tracking

Remote tasks report cost in the S3 result file. The executor publishes cost data exclusively to **CloudWatch** as the `TaskCost` metric with `TaskType` and `CostCategory` dimensions (`llmInputTokens`, `llmOutputTokens`, `llmCostUsd`, `fargateVcpuSeconds`, `fargateCostUsd`). CloudWatch provides native retention, aggregation, and dashboarding — no per-execution cost column exists in `task_execution_log`, since the 90-day TTL + daily cleanup would otherwise discard cost history before it becomes useful for trend analysis.

Monthly cost by task type is queried from CloudWatch via Metrics Insights:

```
SELECT SUM(TaskCost)
FROM "Mosaic/TaskExecutor"
WHERE CostCategory = 'llmCostUsd'
GROUP BY TaskType
```

Standard CloudWatch retention applies (15 months for 1-minute metrics, longer for aggregated periods) — sufficient for all cost-trend analysis without any DB-side concerns.

---

## Partial Execution Pattern

The `DETECT_NEW_STANDARD_VERSIONS` task scans standard version records in pages. For each standard version on a page, the handler checks whether its associated ACC file has been moved to the archive folder; if so, the standard version record is marked as archived. The task is paginated because ACC API calls are slow and subject to rate limits — processing all standards in a single execution would risk timeouts and throttling. When a page completes and more pages remain, the handler returns CONTINUE with the next cursor. The executor publishes a new SQS message with the updated cursor and incremented `continuationIndex`, then continues polling. Each step is tracked in the PostgreSQL execution log.

```mermaid
sequenceDiagram
    participant EB as EventBridge Scheduler
    participant SQS as SQS Task Queue
    participant ECS as ECS Service (Executor)
    participant ACC as Autodesk ACC API
    participant PG as PostgreSQL

    EB->>SQS: Publish DETECT_NEW_STANDARD_VERSIONS<br/>chainId omitted, continuationIndex=0

    loop Until no more pages
        ECS->>SQS: receiveMessage (long-poll)
        SQS-->>ECS: message
        ECS->>ECS: Start visibility heartbeat
        ECS->>PG: INSERT task_execution_log status=STARTED
        ECS->>PG: SELECT 50 standard_versions WHERE cursor > X ORDER BY id LIMIT 50
        PG-->>ECS: standardVersions[], nextCursor, hasMore=true
        loop For each standard version on the page
            ECS->>ACC: GET /files/{fileId} — check parent folder
            ACC-->>ECS: file metadata (folder=Archive? yes/no)
        end
        ECS->>PG: UPDATE standard_version SET archivedAt=now()<br/>WHERE id IN (archived) AND archivedAt IS NULL
        ECS->>SQS: Publish continuation<br/>continuationIndex+1, dedup=chainId-idx
        ECS->>PG: UPDATE task_execution_log status=CONTINUED
        ECS->>SQS: deleteMessage (original)
        ECS->>ECS: Stop heartbeat, continue polling
    end

    Note over ECS: Last page (hasMore=false)
    ECS->>PG: UPDATE task_execution_log status=COMPLETED
    ECS->>SQS: deleteMessage
    Note over ECS: Continue polling for next message
```

### Handler Return Contract

Handlers return a typed result with two possible outcomes:

```typescript
type TaskResult =
  | { status: 'COMPLETE'; cost?: TaskCost }
  | {
      status: 'CONTINUE';
      nextInput: unknown;
      cost?: TaskCost;
      /**
       * Optional delay before the continuation message becomes available for processing.
       * Used for rate-limit backoff, upstream maintenance windows, business-hour deferral,
       * and exponential backoff on persistent errors. If omitted or 0, the continuation is
       * published immediately. If 0 < delaySeconds ≤ 900, the executor uses native SQS
       * DelaySeconds. If delaySeconds > 900, the executor uses EventBridge Scheduler.
       * Must be between 0 and 86400 (24 hours). Longer delays should be modeled as a new
       * cron schedule, not a deferred continuation.
       */
      delaySeconds?: number;
    };

interface TaskCost {
  llmInputTokens?: number;
  llmOutputTokens?: number;
  llmCostUsd?: number;
  fargateVcpuSeconds?: number;
  fargateCostUsd?: number;
}
```

- **COMPLETE**: Task finished successfully. No continuation needed.
- **CONTINUE**: Task has more work to do. Executor publishes a new SQS message with `continuationIndex + 1` and the `nextInput` returned by the handler. The handler packs everything the next step needs — cursor for the next page, reduced page size, accumulated progress counters — into `nextInput`. This single field covers three scenarios:
  - **Forward progress**: new cursor, next page (no `delaySeconds`)
  - **Reduced-scope retry**: same cursor, smaller page size, incremented `retryReducedCount` inside `nextInput` (no `delaySeconds`). Handlers track attempts and enforce their own cap (typically max 3).
  - **Deferred retry**: handler sets `delaySeconds` to postpone the next execution (rate-limit backoff, upstream unavailable, business-hour gating). For delays ≤ 15 min, the executor uses native SQS `DelaySeconds`. For delays > 15 min, the executor uses EventBridge Scheduler — see [Deferred Continuation](#deferred-continuation-reschedule-after-delay) below.

### Deferred Continuation (Reschedule After Delay)

When a handler needs to postpone the next execution (rate-limit backoff, upstream maintenance window, business-hour gating, exponential backoff on persistent errors), it returns `CONTINUE` with an optional `delaySeconds` field. The executor defers publication of the continuation message instead of publishing it immediately. The `delaySeconds` value is bounded to `[0, 86400]` (24 hours).

**Two-path implementation, based on delay length:**

- **Short delay (`0 < delaySeconds ≤ 900`)**: The executor calls `sqs.sendMessage` with the native `DelaySeconds` parameter. SQS holds the message invisible until the delay elapses, then delivers it. No additional infrastructure.
- **Long delay (`900 < delaySeconds ≤ 86400`)**: The executor creates a one-shot EventBridge Scheduler entry with `ScheduleExpression: at(T+delaySeconds)` and `ActionAfterCompletion: DELETE`. The scheduler's target is the SQS Standard queue directly; at the target time, EventBridge Scheduler publishes the continuation message to SQS and deletes itself.

In both cases, the executor then deletes the original SQS message — from SQS's perspective the chain step completed successfully. The `task_execution_log` row is marked `CONTINUED` as usual; the delay is inferable from the gap between this row's `completedAt` and the next row's `startedAt`.

```mermaid
sequenceDiagram
    participant ECS as ECS Executor
    participant Handler as Handler
    participant EBS as EventBridge Scheduler
    participant SQS as SQS Standard Queue
    participant PG as PostgreSQL

    ECS->>Handler: handle(input, ctx)
    Note over Handler: ACC returns 429 Retry-After: 3600
    Handler-->>ECS: { status: 'CONTINUE', nextInput,<br/>delaySeconds: 3600 }

    Note over ECS: delaySeconds > 900, use EventBridge Scheduler
    ECS->>EBS: createSchedule (one-shot, fires at T+3600s)<br/>Target: SQS queue, Input: continuation body
    ECS->>PG: UPDATE task_execution_log status=CONTINUED
    ECS->>SQS: deleteMessage (original)
    ECS->>ECS: Continue polling (executor slot free)

    Note over EBS: 1 hour later
    EBS->>SQS: Publish continuation message
    EBS->>EBS: Self-delete (ActionAfterCompletion=DELETE)
    SQS->>ECS: Deliver to next poll
    ECS->>Handler: handle(input, ctx) — new attempt
```

For short delays (≤ 15 min), the flow is simpler — no scheduler involved, just `sqs.sendMessage` with `DelaySeconds`:

```mermaid
graph LR
    ECS[ECS Executor] -->|sendMessage with<br/>DelaySeconds ≤ 900| SQS[SQS Standard Queue]
    SQS -->|after delay| ECS
```

For long delays (> 15 min), EventBridge Scheduler acts as a "wake-up" primitive. Because the queue is Standard (not FIFO), EventBridge Scheduler can target the SQS queue directly — no relay Lambda is needed (on FIFO queues, a relay Lambda would be required to set `MessageDeduplicationId`, but Standard queues have no such concept).

```mermaid
graph LR
    ECS[ECS Executor] -->|createSchedule| EBS[EventBridge Scheduler]
    EBS -->|fires at T+delay<br/>sendMessage| SQS[SQS Standard Queue]
    SQS --> ECS
```

**Crash recovery**: If the executor crashes between `createSchedule` (or `sendMessage` with `DelaySeconds`) and `deleteMessage(original)`, SQS redelivers the original after the visibility timeout. The handler runs again and (assuming it still returns `CONTINUE` with the same `delaySeconds`) a second continuation is produced. For short delays, SQS holds both copies; for long delays (> 900s), the executor calls `createSchedule` again with the same name and EventBridge Scheduler returns `ConflictException` — the executor treats this as idempotent success and proceeds to delete the SQS message. Either way, the eventual continuation runs one or two extra times, and handler idempotency ensures no data corruption.

**Limits**:

- `delaySeconds` is bounded to `[0, 86400]` (24 hours). Longer delays should be modeled as a new cron schedule, not a deferred continuation — EventBridge Scheduler schedules can technically fire up to 1 year out, but a 24-hour cap keeps operational reasoning tractable.
- The scheduler group `mosaic-task-deferrals` contains all one-shot deferrals. Operators can list active deferrals via `aws scheduler list-schedules --group-name mosaic-task-deferrals` to answer "what tasks are deferred and when will they fire?"
- A `DeferredScheduleBacklog` CloudWatch alarm on the scheduler group fires if the backlog exceeds a threshold (e.g., 100) — catches handlers that defer indefinitely due to bugs.

**When to use vs alternatives**:

| Scenario                             | Use `delaySeconds`                               | Alternative                           |
| ------------------------------------ | ------------------------------------------------ | ------------------------------------- |
| Rate limit `429 Retry-After: N`      | Yes — set `delaySeconds: N`                      | —                                     |
| Upstream maintenance window (hours)  | Yes — set `delaySeconds` up to 24h               | Cron schedule if pattern is recurring |
| Business-hour gating                 | Yes — compute delay to next 9 AM                 | —                                     |
| Exponential backoff after N failures | Yes — `delaySeconds = 2^retryCount * 60`         | —                                     |
| Transient failure (API blip)         | No — throw; SQS visibility timeout handles retry | —                                     |
| "Run again in 1 week"                | No — use a cron schedule instead                 | EventBridge Scheduler rule            |

```typescript
// Task context passed to every handler — allows cooperative cancellation
interface TaskContext {
  signal: AbortSignal; // check signal.aborted or use signal with fetch/DB calls
}

// Handler interface
interface TaskHandler<TInput> {
  handle(input: TInput, ctx: TaskContext): Promise<TaskResult>;
  readonly timeout: number; // Hard timeout in ms — required, no default
}

// Executor framework (poll loop + message processing)

// Validate required environment variables at startup. Missing values cause the
// container to crash on boot, failing the ECS deployment — preferable to runtime
// failures hours later when the first remote task tries to launch.
const required = [
  'TASK_QUEUE_URL',
  'REMOTE_TASK_SUBNETS',
  'REMOTE_TASK_SECURITY_GROUPS',
  // Extend with other env vars required by the executor (QUEUE_ARN, SCHEDULER_ROLE_ARN,
  // DEFERRED_SCHEDULE_GROUP, etc. — see "Executor Environment Variables" in IaC section)
];
for (const key of required) {
  if (!process.env[key]) {
    throw new Error(`Missing required environment variable: ${key}`);
  }
}

const QUEUE_URL = process.env.TASK_QUEUE_URL!;
let isShuttingDown = false;
let currentMessagePromise: Promise<void> | null = null;
let currentExecId: string | null = null;

process.on('SIGTERM', async () => {
  console.log('SIGTERM received — stopping after current message');
  isShuttingDown = true;

  if (currentMessagePromise) {
    const deadline = setTimeout(async () => {
      // Best-effort FAILED write — see "Edge case — cron trigger during active chain"
      // section for the guarantee that SIGTERM attempts to convert STARTED → FAILED.
      // If the DB write succeeds, the STARTED record becomes FAILED (no zombie).
      // If it fails (DB down, timeout), the zombie detection alarm catches it.
      console.log('Graceful shutdown deadline exceeded — attempting best-effort FAILED write');
      try {
        if (currentExecId) {
          await Promise.race([
            statusLog.update({
              where: { id: currentExecId },
              data: {
                status: 'FAILED',
                error: 'SIGTERM deadline exceeded',
                completedAt: new Date().toISOString(),
              },
            }),
            new Promise((_, reject) =>
              setTimeout(() => reject(new Error('DB write timeout')), 3_000)
            ),
          ]);
        }
      } catch (e) {
        console.error('Best-effort FAILED write failed:', e);
      }
      process.exit(1);
    }, 25_000); // 25s — leave 5s buffer before ECS SIGKILL

    await currentMessagePromise;
    clearTimeout(deadline);
  }

  process.exit(0);
});

async function main() {
  while (!isShuttingDown) {
    try {
      const response = await sqs.receiveMessage({
        QueueUrl: QUEUE_URL,
        MaxNumberOfMessages: 1,
        WaitTimeSeconds: 20,
        VisibilityTimeout: 300, // 5 minutes initial
        MessageSystemAttributeNames: ['ApproximateReceiveCount'], // SDK v3 naming
      });

      // Emit poll loop heartbeat metric (fire-and-forget to avoid coupling
      // poll-loop liveness to CloudWatch availability/throttling).
      cloudwatch
        .putMetricData({
          Namespace: 'Mosaic/TaskExecutor',
          MetricData: [{ MetricName: 'PollLoopHeartbeat', Value: 1, Unit: 'Count' }],
        })
        .catch((err) => console.error('PollLoopHeartbeat publish failed:', err));

      if (!response.Messages?.length) continue;

      const sqsMessage = response.Messages[0];
      const abortController = new AbortController();
      const heartbeat = startHeartbeat(sqsMessage.ReceiptHandle!, abortController);
      currentMessagePromise = processMessage(sqsMessage, abortController);
      try {
        await currentMessagePromise;
        // Success (COMPLETE or CONTINUE) — delete the message.
        // If this deleteMessage fails (network error, expired receipt handle) and the
        // handler returned CONTINUE, both the original message (redelivered after visibility
        // timeout) and the continuation message will exist in the queue. Correctness is
        // preserved by handler idempotency — the duplicate produces a spurious
        // task_execution_log row and a wasted handler run but no data corruption.
        // See "Handler Idempotency Requirement".
        await sqs.deleteMessage({
          QueueUrl: QUEUE_URL,
          ReceiptHandle: sqsMessage.ReceiptHandle!,
        });
      } catch (error) {
        // Don't delete — visibility timeout expires, SQS redelivers
        console.error('Message processing failed:', error);
      } finally {
        heartbeat.stop();
        currentMessagePromise = null;
        currentExecId = null;
      }
    } catch (error) {
      if (isShuttingDown) break;
      console.error('Poll error:', error);
      await new Promise((r) => setTimeout(r, 5_000)); // backoff before retrying
    }
  }
}

function startHeartbeat(
  receiptHandle: string,
  abortController: AbortController
): { stop: () => void } {
  const interval = setInterval(async () => {
    try {
      await sqs.changeMessageVisibility({
        QueueUrl: QUEUE_URL,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: 300, // extend by 5 minutes
      });
    } catch (err) {
      console.error('Heartbeat failed — aborting current message:', err);
      clearInterval(interval);
      abortController.abort(new Error('Heartbeat failed: visibility timeout extension rejected'));
      // With desiredCount: 2, a failed heartbeat means SQS may redeliver the message
      // to the other instance. Aborting prevents concurrent execution of the same message.
    }
  }, 4 * 60_000); // every 4 minutes
  return { stop: () => clearInterval(interval) };
}

// processMessage — core task execution logic (called from poll loop)
async function processMessage(
  sqsMessage: SQS.Message,
  abortController: AbortController
): Promise<void> {
  const message = JSON.parse(sqsMessage.Body!);

  // No queue-level or application-level dedup for continuation messages. Duplicate
  // deliveries (e.g., if the executor crashed between publishing a continuation and
  // deleting the original message) are tolerated by handler idempotency:
  //   - DETECT_NEW_STANDARD_VERSIONS: conditional UPDATE (WHERE archivedAt IS NULL)
  //   - CLEANUP_EXECUTION_LOG: DELETE is naturally idempotent
  //   - KIT_MERGER / TEMPLATE_ZIP: S3 PutObject overwrites the same key
  // A duplicate produces a second task_execution_log row and a wasted handler run;
  // no data corruption. See "Handler Idempotency Requirement" for the full contract.

  const chainId = message.chainId ?? crypto.randomUUID();
  const execId = crypto.randomUUID();
  currentExecId = execId; // expose to SIGTERM handler for best-effort FAILED write
  const startedAt = new Date().toISOString();
  const messageScheduledAt = message.scheduledAt ?? startedAt; // Cron: reuse startedAt; Event: preserve publisher's value
  const startTime = Date.now();

  // Guard against infinite continuation chains (buggy handler that never advances cursor).
  // Each continuation is a new SQS message with incremented continuationIndex, so
  // maxReceiveCount never triggers — without this guard, the chain runs forever.
  // continuationIndex is 0-based: a max of 500 allows indices 0..499 = 500 executions.
  const MAX_CONTINUATIONS: Record<string, number> = {
    DETECT_NEW_STANDARD_VERSIONS: 500, // 500 pages × 50 standards = 25,000 standards max
    CLEANUP_EXECUTION_LOG: 100, // 100 batches × 10,000 rows = 1M rows max
    TEMPLATE_ZIP: 1, // No continuation expected (only continuationIndex=0)
    KIT_MERGER: 1, // No continuation expected (only continuationIndex=0)
  };
  const maxCont = MAX_CONTINUATIONS[message.taskType] ?? 100;
  if (message.continuationIndex >= maxCont) {
    throw new Error(
      `Chain ${chainId} exceeded max continuations (${maxCont}) for ${message.taskType}`
    );
  }

  // Write STARTED to execution log (PostgreSQL via Prisma)
  await statusLog.create({
    data: {
      id: execId,
      chainId,
      startedAt,
      scheduledAt: messageScheduledAt,
      taskType: message.taskType,
      status: 'STARTED',
      continuationIndex: message.continuationIndex,
      sqsReceiveCount: parseInt(sqsMessage.Attributes?.ApproximateReceiveCount ?? '1'),
      input: message.input,
    },
  });

  // Hard timeout per task type — prevents indefinite hangs from blocking the queue.
  // With heartbeat-based visibility extension, task timeouts are decoupled from
  // visibility timeout — tasks can run for their full duration without risk of
  // premature redelivery.
  const handler = registry.get(message.taskType);
  if (!handler) {
    throw new Error(`Unknown taskType: ${message.taskType} — no handler registered`);
  }
  const timeout = handler.timeout;
  // abortController is passed in from the poll loop — shared with the heartbeat.
  // Both timeout and heartbeat failure trigger abort on the same controller.
  const timer = setTimeout(
    () => abortController.abort(new Error(`Task timed out after ${timeout}ms`)),
    timeout
  );

  try {
    const ctx = { signal: abortController.signal };
    let result: TaskResult;
    try {
      result = await Promise.race([
        handler.handle(message.input, ctx),
        new Promise<never>((_, reject) => {
          // Check if already aborted (e.g., heartbeat failed during statusLog.create)
          if (abortController.signal.aborted) {
            reject(new Error(`Task aborted before execution`));
            return;
          }
          abortController.signal.addEventListener(
            'abort',
            () => reject(new Error(`Task timed out after ${timeout}ms`)),
            { once: true }
          );
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }

    if (result.status === 'CONTINUE') {
      const continuationBody = JSON.stringify({
        ...message,
        chainId,
        scheduledAt: messageScheduledAt,
        input: result.nextInput,
        continuationIndex: message.continuationIndex + 1,
      });
      const delay = result.delaySeconds ?? 0;

      if (delay > 900) {
        // Long delay (> 15 min): use EventBridge Scheduler one-shot targeting the
        // SQS Standard queue directly. Bounded to 86_400s (24h) by the type contract.
        // The schedule self-deletes after firing (ActionAfterCompletion: DELETE).
        // See "Deferred Continuation" for the full mechanism.
        const fireAt = new Date(Date.now() + delay * 1_000);
        await scheduler.createSchedule({
          Name: `defer-${chainId}-${message.continuationIndex + 1}`, // Unique per step — idempotent on retry
          GroupName: DEFERRED_SCHEDULE_GROUP,
          ScheduleExpression: `at(${fireAt.toISOString().split('.')[0]})`,
          ScheduleExpressionTimezone: 'UTC',
          FlexibleTimeWindow: { Mode: 'OFF' },
          ActionAfterCompletion: 'DELETE',
          Target: {
            Arn: QUEUE_ARN,
            RoleArn: SCHEDULER_ROLE_ARN,
            Input: continuationBody,
          },
        });
      } else {
        // Immediate or short delay (0-900s): native SQS DelaySeconds on Standard queue.
        await sqs.sendMessage({
          QueueUrl: QUEUE_URL,
          MessageBody: continuationBody,
          DelaySeconds: delay,
        });
      }
    }

    await statusLog.update({
      where: { id: execId },
      data: {
        status: result.status === 'COMPLETE' ? 'COMPLETED' : 'CONTINUED',
        completedAt: new Date().toISOString(),
        durationMs: Date.now() - startTime,
      },
    });

    // Emit cost to CloudWatch (not to DB — see "Cost Tracking"). Fire-and-forget
    // so that CloudWatch outages do not block the poll loop.
    if (result.cost) {
      emitCostMetrics(message.taskType, result.cost).catch((err) =>
        console.error('Cost metric publish failed:', err)
      );
    }
    // Returns to poll loop — message deleted by caller on success
  } catch (error) {
    try {
      await statusLog.update({
        where: { id: execId },
        data: {
          status: 'FAILED',
          completedAt: new Date().toISOString(),
          durationMs: Date.now() - startTime,
          error: error.message,
        },
      });
    } catch (logError) {
      console.error('Failed to write FAILED status to execution log:', logError);
      // Original error is preserved — don't let a DB failure mask the handler failure
    }
    throw error; // Re-throw so poll loop knows not to delete the message
  }
}
```

---

## Task Execution Status Tracking (PostgreSQL)

### Why PostgreSQL

PostgreSQL is used for the task execution status log. The execution log is primarily a **debugging tool** — its most common use is answering "what went wrong and why?" during incidents. That question almost always requires correlating the log with domain data (which buildings failed to sync? which kit caused the merge failure?), and that correlation is a single SQL JOIN. The team is 100% Prisma today — one database, one ORM, one set of runbooks. At ~70 writes/day on a shared RDS instance, the incremental cost is zero.

### Table Design

```sql
CREATE TABLE task_execution_log (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  chain_id      UUID NOT NULL,
  started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  scheduled_at  TIMESTAMPTZ,           -- When the chain was scheduled (cron: executor pickup time; event: publisher-provided)
  task_type     TEXT NOT NULL,
  status        TEXT NOT NULL,  -- STARTED | COMPLETED | CONTINUED | FAILED
  continuation_index INTEGER NOT NULL DEFAULT 0,
  sqs_receive_count  INTEGER,
  input         JSONB,         -- Task input, including any progress counters carried across continuations
  error         TEXT,
  duration_ms   INTEGER,
  completed_at  TIMESTAMPTZ,
  expires_at    TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '90 days'
  -- expires_at is set once on INSERT and never updated on status transitions.
  -- Cleanup deletes rows where expires_at < now(), regardless of current status.
);

-- Primary access pattern: full chain history
CREATE INDEX idx_exec_log_chain ON task_execution_log (chain_id, started_at);

-- Latest execution of a given task type
CREATE INDEX idx_exec_log_type ON task_execution_log (task_type, started_at DESC);

-- Currently running / recent failures
CREATE INDEX idx_exec_log_status ON task_execution_log (status, started_at DESC);

-- Retention cleanup
CREATE INDEX idx_exec_log_expires ON task_execution_log (expires_at);
```

> Note: Adding the `scheduled_at` column and dropping the `checkpoint` column requires a Prisma migration (`npx prisma migrate dev --name simplify-task-execution-log`). The new column is nullable; any progress counters that previously lived in `checkpoint` now travel inside `input` instead. Cost data is published to CloudWatch only (see "Cost Tracking") — no `cost` column exists in `task_execution_log`. The Prisma model exposes fields as `scheduledAt` (camelCase) mapped to snake_case columns via `@map`, following the existing schema convention.

### Retention Cleanup

PostgreSQL requires a scheduled cleanup job:

```sql
-- Run daily as part of CLEANUP_EXECUTION_LOG or a dedicated schedule
-- PostgreSQL does not support LIMIT directly in DELETE — use a subquery
DELETE FROM task_execution_log
WHERE id IN (
  SELECT id FROM task_execution_log
  WHERE expires_at < now()
  ORDER BY expires_at
  LIMIT 10000
);
```

This runs as part of the `CLEANUP_EXECUTION_LOG` task — tested once, never touched again.

### Key Query Patterns

| Question                          | SQL                                                                                                                                           |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Is archive detection running now? | `SELECT * FROM task_execution_log WHERE task_type = 'DETECT_NEW_STANDARD_VERSIONS' AND status = 'STARTED' ORDER BY started_at DESC LIMIT 1`   |
| How far along is it?              | Same query — read `input->>'pagesProcessed'` and `input->>'standardsChecked'`                                                                 |
| Full chain history                | `SELECT * FROM task_execution_log WHERE chain_id = $1 ORDER BY started_at`                                                                    |
| Last successful completion?       | `SELECT * FROM task_execution_log WHERE task_type = 'DETECT_NEW_STANDARD_VERSIONS' AND status = 'COMPLETED' ORDER BY started_at DESC LIMIT 1` |
| All currently running tasks       | `SELECT * FROM task_execution_log WHERE status = 'STARTED'`                                                                                   |
| All failures in last 24h          | `SELECT * FROM task_execution_log WHERE status = 'FAILED' AND started_at > now() - INTERVAL '24 hours'`                                       |

### Status Transitions

```mermaid
stateDiagram-v2
    [*] --> STARTED: Executor begins processing
    STARTED --> COMPLETED: Handler returns COMPLETE
    STARTED --> CONTINUED: Handler returns CONTINUE
    STARTED --> FAILED: Unhandled error

    note right of CONTINUED: New SQS message published<br/>with continuationIndex + 1<br/>(covers both forward progress and reduced-scope retries)
    note right of FAILED: SQS redelivers after<br/>visibility timeout (up to maxReceiveCount)
```

### Tracking Reduced-Scope Retries

Every step in a chain has a unique, monotonically increasing `continuationIndex`. The primary way to identify reduced-scope retries in the execution log is `input->>'retryReducedCount' > 0`. You can also compare consecutive `input` fields — if the cursor stays the same but `pageSize` decreases, it was a reduced-scope retry.

Two independent retry mechanisms exist and should not be conflated:

1. **SQS redelivery** (transparent to handler): The executor crashes or does not delete the message, SQS redelivers it after visibility timeout expires. The handler receives identical `input` — it cannot tell it's a retry. Same `continuationIndex`, incremented `sqsReceiveCount`.

2. **Handler-initiated scope reduction** (within a single execution): The handler catches an error internally (e.g., ACC API timeout via `withRetry` exhaustion), decides to return CONTINUE with the same cursor but smaller `pageSize`, and increments `input.retryReducedCount`. The executor publishes a new message with `continuationIndex + 1`.

```mermaid
graph LR
    subgraph ChainA ["Scenario A: SQS Redelivery (transient failure)"]
        direction TB
        A22[idx=22 COMPLETED<br/>cursor=p22, pageSize=50] --> A23F[idx=23 FAILED<br/>cursor=p23, pageSize=50<br/>ACC API timeout]
        A23F -.->|SQS redeliver<br/>sqsReceiveCount=2| A23S[idx=23 COMPLETED<br/>cursor=p23, pageSize=50]
        A23S --> A24[idx=24 COMPLETED<br/>cursor=p24, pageSize=50]
    end

    subgraph ChainB ["Scenario B: Handler-Initiated Scope Reduction"]
        direction TB
        B22[idx=22 COMPLETED<br/>cursor=p22, pageSize=50] --> B23[idx=23 CONTINUED<br/>cursor=p23, pageSize=50<br/>handler catches timeout]
        B23 --> B24[idx=24 COMPLETED<br/>cursor=p23, pageSize=25<br/>retryReducedCount=1]
        B24 --> B25[idx=25 COMPLETED<br/>cursor=p24, pageSize=50]
    end

    style A23F fill:#f96,stroke:#333
    style A23S fill:#9f9,stroke:#333
    style B23 fill:#ff9,stroke:#333
    style B24 fill:#ff9,stroke:#333
```

- **Scenario A**: idx=23 fails (unhandled error, message not deleted). SQS redelivers after visibility timeout. On the second attempt the transient issue is gone — handler succeeds with full scope. No scope reduction needed.
- **Scenario B**: idx=23 handler catches the ACC timeout internally (e.g., `withRetry` exhausts 3 attempts). Instead of throwing, it returns CONTINUE with same cursor but `pageSize=25` and `retryReducedCount=1` inside `nextInput`. The executor publishes a new message at idx=24. The reduced page succeeds.

### Failure with Reduced Scope

**Scenario A — SQS redelivery succeeds (transient failure):**

| chainId   | cont_idx | sqsRecv | input                                        | status    |
| --------- | -------- | ------- | -------------------------------------------- | --------- |
| chain-abc | 23       | 1       | cursor:"p23", pageSize:50, pagesProcessed:22 | FAILED    |
| chain-abc | 23       | 2       | cursor:"p23", pageSize:50, pagesProcessed:22 | COMPLETED |
| chain-abc | 24       | 1       | cursor:"p24", pageSize:50, pagesProcessed:23 | COMPLETED |

The handler receives the exact same message on redelivery. The transient issue (network blip, API throttle) has resolved — full scope succeeds.

**Scenario B — Handler-initiated scope reduction (persistent failure pattern):**

| chainId   | cont_idx | sqsRecv | input                                          | status    |
| --------- | -------- | ------- | ---------------------------------------------- | --------- |
| chain-abc | 23       | 1       | cursor:"p23", pageSize:50, retryReducedCount:0 | CONTINUED |
| chain-abc | 24       | 1       | cursor:"p23", pageSize:25, retryReducedCount:1 | COMPLETED |

The handler catches the ACC timeout within a single execution (via `withRetry` exhaustion), decides the failure is likely scope-related (too many records), and returns CONTINUE with smaller `pageSize`. The executor publishes a new message at idx=24. No SQS redelivery involved. Note: the CONTINUED row (idx=23) records the input the handler _received_ (pageSize:50). The reduced pageSize:25 appears in the _next_ row (idx=24) because that's the input of the continuation message.

Handlers enforce their own retry cap (typically max 3) via `input.retryReducedCount`:

```typescript
const retryCount = input.retryReducedCount ?? 0;
if (retryCount >= 3) {
  throw new Error('Max reduced-scope retries exceeded');
  // Executor catches → FAILED → SQS redelivers → eventually DLQ
}
return {
  status: 'CONTINUE',
  nextInput: {
    ...input,
    cursor: sameCursor,
    pageSize: smallerPageSize,
    retryReducedCount: retryCount + 1,
  },
};
```

---

## Task Types

| Task Type                      | Trigger                | Partial Execution       | Notes                                                            |
| ------------------------------ | ---------------------- | ----------------------- | ---------------------------------------------------------------- |
| `TEMPLATE_ZIP`                 | EventBridge rule → SQS | No                      | Triggered by `template.created` event                            |
| `KIT_MERGER`                   | EventBridge rule → SQS | No                      | Triggered by `kit.finalized` event                               |
| `DETECT_NEW_STANDARD_VERSIONS` | EventBridge cron → SQS | Yes — cursor re-enqueue | Planned — detects archived ACC files and marks standard versions |
| `CLEANUP_EXECUTION_LOG`        | EventBridge cron → SQS | No                      | Daily cleanup of expired execution log rows                      |

## Example: KIT_MERGER (PDF Concatenation)

This section traces the KIT_MERGER task end-to-end. KIT_MERGER concatenates all standard PDFs in a kit into a single merged PDF and uploads it to S3.

### Flow

The backend publishes a `KIT_MERGER` event to the SQS Standard queue. Two executor instances may receive and process concurrent events for the same kit in rare cases (rapid edits, redelivery overlap) — the outcome is wasted work, not data corruption, because S3 PutObject is idempotent and last-writer-wins reflects the final kit state (see "Why no entity-level locks").

The executor's poll loop receives the message from SQS. The executor:

1. Parses the SQS message body
2. Generates a `chainId` (first message in chain)
3. Writes `STARTED` to `task_execution_log`
4. Dispatches to the KIT_MERGER handler — which calls the `PdfMerger` class
5. On success: writes `COMPLETED` to `task_execution_log`, calls `sqs.deleteMessage`, continues polling
6. On failure: writes `FAILED` to `task_execution_log`, does NOT delete the message — SQS redelivers after visibility timeout (up to 3 attempts), then routes to DLQ

```mermaid
sequenceDiagram
    participant BE as Backend (kitService)
    participant SQS as SQS Standard Queue
    participant ECS as ECS Service (Executor)
    participant PG as PostgreSQL (task_execution_log)
    participant GQL as GraphQL API
    participant S3 as S3 (PDFs)
    participant S3Out as S3 (Output)
    participant DLQ as Dead Letter Queue

    BE->>SQS: SendMessage (taskType: KIT_MERGER)
    ECS->>SQS: receiveMessage (long-poll)
    SQS-->>ECS: message
    ECS->>ECS: Start visibility heartbeat
    ECS->>PG: INSERT task_execution_log status=STARTED

    ECS->>GQL: kit(id) — fetch standards list
    GQL-->>ECS: standards[0..N]

    loop For each standard
        ECS->>GQL: standardDocumentLinks(standardVersionId)
        GQL-->>ECS: downloadUrl
        ECS->>S3: HTTP GET downloadUrl
        S3-->>ECS: PDF bytes
    end

    ECS->>ECS: pdf-lib: merge all pages
    ECS->>S3Out: PutObject kits/merged-pdfs/{kitId}/{name}.pdf

    alt Success
        ECS->>PG: UPDATE task_execution_log status=COMPLETED
        ECS->>SQS: deleteMessage
        Note over ECS: Continue polling
    else Failure (transient)
        ECS->>PG: UPDATE task_execution_log status=FAILED
        Note over ECS: Message not deleted, SQS redelivers
        ECS->>SQS: receiveMessage (redelivery)
        SQS-->>ECS: same message (attempt 2 of 3)
    else Failure (persistent, 3 attempts exhausted)
        SQS->>DLQ: Message moved to DLQ
        note over DLQ: Operator inspects and redrives
    end
```

### SQS Message

```json
{
  "taskType": "KIT_MERGER",
  "continuationIndex": 0,
  "input": {
    "kitId": "7b3a1e9c-8f42-4d6a-9e8c-1f2b3d4e5a6b",
    "targetBucket": "mosaic-task-output"
  },
  "scheduledAt": "2026-03-24T12:00:00Z"
}
```

`chainId` is omitted — the executor generates it on first receipt (see section 3.1). `continuationIndex` stays at `0` — this is an atomic task with no continuation. The `chainId` will only ever have one or a few `task_execution_log` rows (one per attempt if retries occur).

### Why No Partial Execution

`pdf-lib` requires all standard PDFs in memory to produce the final merged document — pages are copied sequentially into a single `PDFDocument` and then serialized. There is no intermediate output that can be checkpointed and resumed. A single kit merge is therefore atomic: it either completes fully or fails entirely.

SQS automatic retry (up to `maxReceiveCount=3`) handles transient failures — API timeouts, temporary S3 errors, throttling. Persistent failures (corrupt PDF, missing standard, authorization error) exhaust all retries and land in the DLQ with the full `input` preserved, allowing the operator to inspect the `kitId`, fix the underlying issue, and redrive.

---

## Retry and Error Handling

```mermaid
stateDiagram-v2
    [*] --> InFlight: Executor receives message via long-poll

    InFlight --> Complete: Handler returns COMPLETE
    InFlight --> Continuing: Handler returns CONTINUE

    Continuing --> InFlight: Continuation message delivered<br/>continuationIndex + 1

    Complete --> [*]: Executor calls deleteMessage

    InFlight --> RetryWait: Unhandled error, message not deleted
    RetryWait --> InFlight: Visibility timeout expires<br/>ApproximateReceiveCount <= maxReceiveCount
    RetryWait --> DLQ: ApproximateReceiveCount > maxReceiveCount
    DLQ --> InFlight: Manual redrive
```

### Visibility Timeout Strategy

- **Initial timeout**: 5 minutes — set on `receiveMessage`. Short enough for fast failure recovery if the executor crashes.
- **Heartbeat extension**: The executor calls `sqs.changeMessageVisibility` every 4 minutes while processing, extending visibility by 5 minutes each time. This decouples task duration from visibility timeout — tasks can run for their full handler timeout without risk of premature redelivery.
- **On crash**: If the executor crashes (OOM, SIGKILL), the heartbeat stops and the message becomes visible after the last-extended timeout (at most 5 minutes). This is faster failure recovery than a naive fixed-timeout approach where visibility is set once to the task's maximum duration.
- **No ack on crash**: If the executor process dies, the message automatically reappears after the last-extended visibility timeout expires and is redelivered by SQS.
- **Heartbeat failure tradeoff**: If the heartbeat fails (e.g., receipt handle expired) but the handler is still running, the abort signal fires and the handler should stop. However, if the `statusLog.update` on the error path hangs (e.g., RDS degradation), the heartbeat interval has already been cleared — the message becomes visible after the last-extended timeout (~5 minutes). During RDS degradation, this delay is acceptable since the next executor would also struggle with DB writes.

### DLQ Processing

- Messages land in DLQ after 3 failed delivery attempts (`ApproximateReceiveCount > maxReceiveCount`)
- CloudWatch alarm fires when `ApproximateNumberOfMessagesVisible` on DLQ > 0
- Operator redrives via AWS Console or `aws sqs start-message-move-task`
- DLQ messages retain full `input` (including any progress counters the handler was carrying) so partial progress is preserved on redrive
- `task_execution_log` table shows the full chain history including all failures — operator can see exactly where and why the chain broke

### Retry Semantics

Retry is handled entirely by SQS semantics: failed tasks (message not deleted) remain in the queue after the visibility timeout expires and are redelivered up to `maxReceiveCount` times. No application-level retry counters or circuit breakers — SQS `ApproximateReceiveCount` tracks delivery attempts, and messages exceeding `maxReceiveCount` are routed to the DLQ. Continuation re-enqueue (for pagination) and SQS redrive (for failures) are the only two retry paths.

### Handler Idempotency Requirement

All handlers MUST be idempotent. This is critical because multiple edge cases can cause the same logical step to execute more than once:

1. **SQS redelivery**: If the Fargate task crashes after completing work but before exiting cleanly, SQS redelivers the same message. The handler re-processes the same input — idempotency (upsert, conditional UPDATE, S3 overwrite) absorbs this safely.
2. **Continuation race**: If the executor crashes between publishing a continuation message and deleting the original, both the original message (redelivered by SQS after the visibility timeout) and the continuation message exist in the queue. Both get processed; idempotency ensures the duplicate work produces no data corruption, only a spurious `task_execution_log` row and a wasted handler run.
3. **Concurrent event-driven deliveries**: For KIT_MERGER / TEMPLATE_ZIP, two SQS messages for the same entity may be processed concurrently by two executor instances (see "Why no entity-level locks" below).
4. **Duplicate cron triggers**: EventBridge Scheduler guarantees at-least-once delivery, not exactly-once.

In practice, this means:

- `DETECT_NEW_STANDARD_VERSIONS`: Use conditional UPDATE (e.g., `WHERE archivedAt IS NULL`) so re-marking an already-archived record is a no-op
- `CLEANUP_EXECUTION_LOG`: DELETE is naturally idempotent
- `TEMPLATE_ZIP` / `KIT_MERGER`: S3 PutObject overwrites the same key — naturally idempotent

### Why No Entity-Level Locks

KIT_MERGER and TEMPLATE_ZIP handlers may occasionally run concurrently for the same entity (same `kitId` or `templateId`). This can occur when:

- A user makes rapid successive edits (publishing two events 10-60s apart while the first is still processing)
- Multiple users edit the same entity at nearly the same time, each save producing an event
- EventBridge at-least-once delivery produces duplicate events
- An SQS delete failure causes redelivery that overlaps with a fresh event
- An operator manually redrives a DLQ message while a new event arrives

Probability assessment for the current system:

| Scenario                          | Likelihood | Outcome (without locks)                                                                       |
| --------------------------------- | ---------- | --------------------------------------------------------------------------------------------- |
| Rapid successive user edits       | Moderate   | Wasted work; final S3 object reflects the final kit state (last-writer-wins)                  |
| Multi-user concurrent edit        | Low        | Each handler fetches current state from backend; final save produces the authoritative result |
| Redelivery + fresh event overlap  | Low        | Wasted work; idempotent S3 PutObject handles it                                               |
| At-least-once delivery duplicates | Low        | Same as above                                                                                 |
| Manual DLQ redrive collision      | Very rare  | Same as above                                                                                 |

In virtually every scenario, the outcome is **wasted work (duplicate PDF merge / ZIP build), not data corruption** — both handlers fetch the current entity state from the backend, produce a correct output, and write to the same S3 key (last-writer-wins).

We accept this wasted work rather than introducing Postgres advisory locks because:

- Volume is low (tens of kit/template edits per day; wasted work is a fraction of that)
- Handlers are already required to be idempotent for other reasons (SQS redelivery, continuation race, at-least-once cron)
- Advisory locks would serialize but not eliminate duplicate work (the second handler still runs after the first)
- Added complexity (lock lifecycle, session vs transaction scope, leaked lock recovery) is not warranted for the observed failure mode
- Standard queue loses FIFO's message-group exclusivity — but the protection FIFO provided was against the same class of duplicate processing that handler idempotency already handles

If observed wasted work becomes meaningful (measurable impact on ACC API budget, Fargate cost, or S3 write costs), add Postgres advisory locks at handler entry as a follow-up:

```typescript
// Transaction-scoped advisory lock at handler start — auto-released on commit/rollback.
// Covers the DB portion of the handler; S3 PutObject after commit relies on last-writer-wins.
await prisma.$transaction(async (tx) => {
  await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${'kit-' + kitId}))`;
  // ... handler logic that reads and writes DB state ...
});
```

---

## Monitoring and Observability

### CloudWatch Metrics

The executor publishes custom metrics to the `Mosaic/TaskExecutor` namespace:

| Metric               | Dimensions                 | Description                                                        |
| -------------------- | -------------------------- | ------------------------------------------------------------------ |
| `TaskDuration`       | `TaskType`                 | Execution time in ms                                               |
| `TaskSuccess`        | `TaskType`                 | Count of successful completions                                    |
| `TaskFailure`        | `TaskType`                 | Count of failures                                                  |
| `TaskContinuation`   | `TaskType`                 | Count of re-enqueue events                                         |
| `RecordsProcessed`   | `TaskType`                 | Domain records processed per execution                             |
| `PollLoopHeartbeat`  | —                          | Emitted every poll cycle; absence triggers `PollLoopStalled` alarm |
| `RemoteTaskDuration` | `TaskType`                 | Time from ecs.runTask to task STOPPED                              |
| `TaskCost`           | `TaskType`, `CostCategory` | Per-execution cost (LLM, Fargate)                                  |

### Standard SQS Metrics (No Custom Code Required)

- `ApproximateNumberOfMessagesVisible` — queue depth
- `ApproximateAgeOfOldestMessage` — latency indicator
- `NumberOfMessagesSent` / `NumberOfMessagesDeleted`
- `ApproximateNumberOfMessagesNotVisible` — in-flight count

### Alarms

| Alarm                     | Condition                                                                                                                                | Action                                 |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `DLQNotEmpty`             | DLQ visible messages > 0                                                                                                                 | SNS → PagerDuty                        |
| `QueueDepthHigh`          | Main queue depth > 100 for 15min                                                                                                         | SNS → Slack                            |
| `OldestMessageAge`        | Age > 30 minutes                                                                                                                         | SNS → Slack                            |
| `TaskFailureRate`         | Failure count > 5 in 10min                                                                                                               | SNS → Slack                            |
| `ZombieStartedRecord`     | Custom metric emitted by executor on startup when it detects a `status=STARTED` row older than 2× task timeout (stale from OOM kill)     | SNS → Slack                            |
| `ExecutorDown`            | ECS RunningTaskCount < 2 for 2min                                                                                                        | SNS -> PagerDuty                       |
| `PollLoopStuck`           | Custom metric `PollLoopHeartbeat` not received for 5min                                                                                  | SNS -> Slack                           |
| `RemoteTaskLaunchFailed`  | `ecs.runTask` returns error                                                                                                              | SNS → Slack (capacity/IAM/quota issue) |
| `RemoteTaskTimeout`       | Remote task exceeded timeout + 60s buffer                                                                                                | SNS → Slack                            |
| `CleanupTaskFailed`       | No successful `CLEANUP_EXECUTION_LOG` completion in 48 hours                                                                             | SNS → Slack (table growing unbounded)  |
| `NoProgressWhileQueued`   | `TaskSuccess` count = 0 for 15min AND `ApproximateNumberOfMessagesVisible` > 0 (executor running but never completing work — crash loop) | SNS → Slack                            |
| `DeferredScheduleBacklog` | Count of schedules in the `mosaic-task-deferrals` group > 100 (handler deferring indefinitely due to bug, or upstream outage prolonged)  | SNS → Slack                            |

### Dashboard

CloudWatch dashboard contents:

- Queue depth over time (main queue + DLQ)
- Task duration (p50, p90, p99) per task type
- Success/failure/continuation rate per task type
- DLQ message count
- Records processed per sync cycle
- PostgreSQL `task_execution_log` table size and row counts

---

## Infrastructure as Code (CDK)

> **Note**: Detailed CDK code will be written during implementation. The snippets below are illustrative only — do not use as-is.

Key resources to provision:

| Resource                             | Type                                       | Notes                                                                                                                                                    |
| ------------------------------------ | ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mosaic-tasks`                       | SQS Standard Queue                         | `visibilityTimeout=5min`, `maxReceiveCount=3` → DLQ. Native `DelaySeconds` support for deferred continuations ≤ 15 min.                                  |
| `mosaic-tasks-dlq`                   | SQS Standard DLQ                           | 14-day retention for incident investigation                                                                                                              |
| `task_execution_log`                 | PostgreSQL table (Prisma migration)        | `id` UUID PK, indexes on `chain_id`, `task_type`, `status`, `expires_at`                                                                                 |
| ECS Fargate Service                  | `desiredCount: 2`, `cpu=256`, `memory=512` | Two instances for crash resilience and parallelism                                                                                                       |
| ECS Fargate Task Definition          | `apps/task-executor` container             | `cpu=256`, `memory=512`                                                                                                                                  |
| EventBridge Scheduler rules          | 2 cron tasks                               | DETECT_NEW_STANDARD_VERSIONS (planned), CLEANUP_EXECUTION_LOG (planned)                                                                                  |
| EventBridge Rules                    | 2 event-driven tasks                       | TEMPLATE_ZIP, KIT_MERGER                                                                                                                                 |
| `mosaic-task-deferrals`              | EventBridge Scheduler group                | One-shot schedules for deferred continuations > 15 min; target SQS queue directly. Schedules self-delete after firing (`ActionAfterCompletion: DELETE`). |
| `mosaic-task-results`                | S3 Bucket                                  | Lifecycle policy: delete objects after 7 days. Stores remote task input/result files                                                                     |
| Remote task Fargate task definitions | ECS Task Definitions                       | Per agentic task type. Multi-container (agent + MCP server sidecars)                                                                                     |

### Executor Environment Variables

The executor's Fargate task definition must set the following environment variables. The executor validates all required variables at startup — missing values cause the container to crash on boot, failing the ECS deployment rather than deferring failure to runtime.

| Env Var                       | Value                                                                                               | Provided By (CDK)                                   |
| ----------------------------- | --------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| `TASK_QUEUE_URL`              | SQS queue URL                                                                                       | `queue.queueUrl`                                    |
| `QUEUE_ARN`                   | SQS queue ARN — used as EventBridge Scheduler target for deferred continuations > 15 min            | `queue.queueArn`                                    |
| `REMOTE_TASK_SUBNETS`         | Comma-separated private subnet IDs where remote Fargate tasks launch (same subnets as the executor) | `vpc.privateSubnets.map(s => s.subnetId).join(',')` |
| `REMOTE_TASK_SECURITY_GROUPS` | Comma-separated security group IDs for remote Fargate tasks (typically the same SG as the executor) | `executorSecurityGroup.securityGroupId`             |
| `SCHEDULER_ROLE_ARN`          | IAM role ARN used by EventBridge Scheduler to publish to SQS (for deferred continuations > 15 min)  | `schedulerRole.roleArn`                             |
| `DEFERRED_SCHEDULE_GROUP`     | EventBridge Scheduler group name (`mosaic-task-deferrals`)                                          | `deferredScheduleGroup.name`                        |
| `RESULT_BUCKET`               | S3 bucket for remote task result files                                                              | `resultBucket.bucketName`                           |

**CDK responsibility**: These env vars must be set in the executor's Fargate task definition by the CDK stack. AWS does not provide subnet or security group information to containers automatically — this is an explicit wiring contract between the CDK infrastructure code and the executor runtime. The executor's startup validation (see the required-env-var check at the top of the executor code in section 3.6) makes missing values detectable at deployment time rather than at runtime.

### IAM Role Permissions

| Role                                    | Required Permissions                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `executorRole` (ECS task role)          | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` (continuations), `sqs:GetQueueAttributes`, `cloudwatch:PutMetricData`, `s3:GetObject` + `s3:PutObject`, `secretsmanager:GetSecretValue` (RDS credentials), `ecs:RunTask`, `ecs:DescribeTasks`, `ecs:StopTask`, `ecs:ListTasks`, `iam:PassRole` (remote task execution role + executor role + deferral scheduler role), `scheduler:CreateSchedule`, `scheduler:GetSchedule` (deferred continuations > 15 min — scoped to the `mosaic-task-deferrals` group). |
| `schedulerRole` (EventBridge Scheduler) | `sqs:SendMessage` (task queue) — used by cron schedules and one-shot deferral schedules to publish directly to the queue.                                                                                                                                                                                                                                                                                                                                                                                                                               |

---

## Decision Log

| Decision                                                      | Rationale                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| SQS Standard queue (not FIFO)                                 | FIFO's main features — same-group exclusivity and `MessageDeduplicationId` — turned out not to be load-bearing for this system. Continuation ordering is enforced at publication time (page N+1 cannot exist until page N completes, since the cursor comes from N's response). Cron non-overlap is enforced by the handler-level in-progress guard. Event-driven tasks (KIT_MERGER, TEMPLATE_ZIP) tolerate concurrent same-entity processing via handler idempotency and S3 last-writer-wins (see "Why no entity-level locks"). Continuation duplicates from executor crashes are absorbed by handler idempotency — no dedup layer is needed at the queue or application level. The Standard queue provides native per-message `DelaySeconds` for deferred continuations up to 15 min (replacing the FIFO-era EventBridge Scheduler + relay Lambda for short delays). Long delays (> 15 min) still use EventBridge Scheduler but can target the Standard queue directly (no relay Lambda needed, since Standard queues have no dedup-ID requirement). |
| No entity-level exclusivity for event tasks                   | KIT_MERGER and TEMPLATE_ZIP handlers may run concurrently for the same entity when a user makes rapid successive edits, multiple users edit concurrently, or SQS redelivery overlaps with a fresh event. We accept this rather than add Postgres advisory locks: volume is low (tens of edits per day), handler idempotency is already required for other reasons, S3 PutObject is naturally idempotent (last-writer-wins reflects the final state), and wasted work is a small cost compared to lock-lifecycle complexity. If wasted work becomes meaningful (measurable impact on API/Fargate/S3 budget), advisory locks can be added as a follow-up at handler entry. See "Why no entity-level locks".                                                                                                                                                                                                                                                                                                                                              |
| Partial state in message body                                 | No external state store needed for orchestration; message is self-contained; DLQ redrives preserve progress                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `chainId` correlation                                         | Ties all continuation steps and retries of one logical run; enables `SELECT ... WHERE chain_id = $1` full chain history queries                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `continuationIndex` (not `attempt`)                           | Tracks logical progress through the chain, distinct from SQS `ApproximateReceiveCount` which tracks delivery retries                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| No dedup layer for continuation messages                      | Standard SQS does not deduplicate messages, and the executor does not add its own dedup query. Duplicate continuation messages (produced when the executor crashes between publishing a continuation and deleting the original) are processed twice; handler idempotency ensures no data corruption. A duplicate produces a spurious `task_execution_log` row and a wasted handler run — an acceptable cost given how rarely the crash scenario occurs. An application-level dedup check against `task_execution_log` was considered and rejected: it would add a DB query per message (~1ms), introduce a failure mode (DB unavailability), and provide only opportunistic savings since handler idempotency is already required for other reasons.                                                                                                                                                                                                                                                                                                   |
| Single `CONTINUE` result type (no separate retry variant)     | Reduced-scope retries are a handler concern, not an executor concern. Handlers return CONTINUE with same cursor + smaller scope and track retry count in `input.retryReducedCount`. This keeps the executor simple (one code path) and dedup trivially correct (every message gets a unique monotonic `continuationIndex`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ECS Fargate Service (not Lambda or Pipes)                     | Executor owns full SQS message lifecycle (receive, delete, visibility timeout extension via heartbeat); enables fast failure recovery; eliminates unverified EventBridge Pipes `<$.body>` input transform assumption. Tradeoff: always-on service (~$7/mo for 2 instances) instead of per-message Fargate tasks.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| PostgreSQL for execution log                                  | The log is a debugging tool most valuable JOINed with domain data. The team is 100% Prisma today — one database, one ORM, one set of runbooks. At ~70 writes/day on a shared RDS instance, the incremental cost is zero.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Single executor image for all 4 task types                    | Reduces deployment surface; handlers are pure functions with no shared mutable state                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| No GraphQL CRUD for scheduling                                | Scheduling is infrastructure config (EventBridge rules in CDK), not product API surface                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| CloudWatch instead of DB metrics                              | CloudWatch provides retention, aggregation, dashboards, and alarms at no extra development cost                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Visibility timeout heartbeat strategy                         | 5 minutes initial + heartbeat extension every 4 minutes via `changeMessageVisibility`. Decouples task duration from visibility timeout — tasks can run for their full handler timeout without risk of premature redelivery. On crash, heartbeat stops and message becomes visible within 5 minutes for fast failure recovery.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| maxReceiveCount = 3                                           | Balances retry opportunity against stuck-message latency; DLQ provides manual recovery path                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Hard `taskTimeout` per task type                              | Prevents indefinite hangs from blocking the queue; ensures messages eventually reach DLQ even if the handler never returns. Timeout is a required property on the `TaskHandler` interface — single source of truth, no static map.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Handler idempotency requirement                               | Multiple edge cases (SQS redelivery, continuation race outside dedup window, at-least-once cron) can cause duplicate execution; all handlers must tolerate re-processing                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Two-instance executor service (desiredCount: 2)               | Always-on ECS Service with 2 instances provides crash resilience (one instance can fail without blocking all task types) and parallelism (independent events processed concurrently). Cost is ~$7/mo — negligible. Standard SQS delivers messages in arbitrary order across consumers; continuation chains self-order by publication causality and event-driven tasks rely on handler idempotency.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| No queue-level dedup for cron triggers                        | Standard SQS does not deduplicate messages. Cron trigger duplicates (rare; EventBridge Scheduler is at-least-once) are handled by the handler-level in-progress guard, which queries `task_execution_log` for any `STARTED` row for the same task type before starting a new chain. The staleness threshold (2× task timeout) covers zombie STARTED rows from OOM-killed containers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| No metrics aggregation tasks                                  | CloudWatch handles retention and aggregation natively via retention policies and Math expressions — no custom task types needed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Handler-level retry cap (max 3 via input)                     | Handlers that support reduced-scope retry track `input.retryReducedCount` and throw after 3 attempts. More flexible than executor-level enforcement — different handlers can have different caps or no cap at all.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| No separate `checkpoint` field (merged into `input`)          | The original design had distinct `input` (parameters for next step) and `checkpoint` (accumulated progress) fields on both messages and TaskResult. The separation was conceptual rather than functional — the executor treated both identically (passed to handler, carried into continuation messages), TypeScript didn't enforce the immutable/mutable distinction, and for atomic tasks (KIT_MERGER, TEMPLATE_ZIP) `checkpoint` was always `{}`. Merging them into a single `input` field simplifies the message schema, TaskResult type, handler signature, and DB column. Handlers pack accumulated counters (e.g., `pagesProcessed`, `retryReducedCount`) into `input` on each CONTINUE — the handler owns what "next step state" looks like without the framework imposing a split.                                                                                                                                                                                                                                                            |
| Stale `STARTED` staleness threshold                           | OOM-killed containers leave permanent `STARTED` records; without a 2× timeout staleness check, the in-progress guard silently blocks all cron triggers for 90 days                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Remote Task Adapter for isolation                             | Adapter pattern hides local vs remote execution behind the same `TaskHandler` interface. Remote tasks run in isolated Fargate containers with their own CPU/memory/sidecars. S3 for result communication. Executor handles all SQS mechanics — remote containers are pure functions (input → result). Primary use case: agentic tasks with AI agents and MCP servers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| DETECT_NEW_STANDARD_VERSIONS as local handler (not remote)    | DETECT_NEW_STANDARD_VERSIONS is a straightforward paginated task (read standard versions from Postgres, check ACC file locations, conditionally mark archived). It does not need its own container, MCP servers, or extra CPU/memory. The Remote Task Adapter is reserved for tasks that genuinely need isolation — agentic tasks with unpredictable resource usage and sidecar dependencies.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Swiss army knife image for remote tasks (initially)           | Remote tasks that share the executor's codebase use the same monolithic Docker image with a different command override (`remote-runner.js`). Avoids build complexity (multiple Dockerfiles, ECR repos, CI/CD pipelines). MCP server deployment varies by transport: stdio-transport MCP servers (the primary method) run as child processes inside the agent container and must have their runtimes bundled into the agent's image; HTTP-transport MCP servers run as sidecars with their own images (independent release cycles, multi-runtime support). Both patterns can coexist within a single task. Split into per-task-type images when stdio MCP server dependencies require runtimes not in the monolith (Python, Go).                                                                                                                                                                                                                                                                                                                        |
| Deferred continuation via optional `delaySeconds` on CONTINUE | Keeps the result state machine to two statuses (COMPLETE, CONTINUE) instead of adding a DEFER variant. A handler returning `CONTINUE` with `delaySeconds > 0` signals "publish the continuation later." For delays ≤ 15 min, the executor uses native SQS `DelaySeconds` on `sendMessage` — no additional infrastructure. For delays > 15 min (up to 24h), the executor creates a one-shot EventBridge Scheduler targeting the SQS Standard queue directly. Bounded to 24 hours — longer delays should use a cron schedule. Primary use cases: rate-limit backoff (`429 Retry-After`), upstream maintenance windows, business-hour gating, exponential backoff on persistent errors.                                                                                                                                                                                                                                                                                                                                                                   |

---

## References

- [Amazon SQS Standard Queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html)
- [SQS DelaySeconds](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-delay-queues.html)
- [Amazon EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/what-is-scheduler.html)
- [AWS ECS Service Deployment](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs-services.html)
- [AWS Fargate Task Networking](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/fargate-task-networking.html)
- [SQS ChangeMessageVisibility](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html)
- [SQS Dead-Letter Queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [SQS Message Redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html)
