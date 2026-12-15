# Searching and filtering workflow instances

* Author(s): Javier Aliaga
* State: Draft
* Updated: 2026-12-15

## Overview

This proposal affects the workflow engine in daprd, the actor state stores in components-contrib, the durabletask protos, the SDKs, the CLI and the docs.

It proposes the following:

- `ListInstances` filters workflow instances by runtime status, workflow name, instance ID prefix, created-time range, completed-time range and duration, one page at a time.
- A state store that has the index serves these filters from it. On MongoDB and PostgreSQL v2, for a filter on one attribute, a page reads about as many index entries as it returns, whatever the number of instances.
- Every other case is served by the scan of dapr/dapr#11367: daprd reads every metadata row of the app and filters it. That covers stores without the index, MongoDB while it builds its indexes, the flag off, and the time until the backfill completes.
- daprd sends the index attributes on every save, whatever the flag. Instances saved before the upgrade are added to the index by an automatic backfill in daprd.
- A preview feature flag, `WorkflowsListIndex`, chooses whether `ListInstances` reads the index or the scan.

It follows the same line as `KeysLike`, the state store feature behind `ListInstanceIDs`: a basic filtering tool built into the state store, that works with no extra setup. It does not replace the event sink of dapr/proposals#77, which is more powerful but requires users to implement and run their own collector.

## Background

Dapr 1.19 added `ListInstanceIDs` (dapr/dapr#9729). It returns instance IDs only, with a page size and a continuation token. To find workflows by status or age, a client lists every ID and then reads the metadata of each instance. With tens of thousands of instances (60 to 70 thousand in one production deployment) this is slow and costly, and users query the state store directly instead (dapr/dapr#11100).

The use cases in dapr/dapr#11100:

- Operations: find workflows RUNNING for longer than N hours.
- Reporting: count workflows COMPLETED in a date range.
- Duration: workflows running for longer than N hours, and how long finished workflows took.

There are several ways to serve these filters, with very different costs at scale.

## Related Items

### Related proposals

- dapr/proposals#93: RPCs for workflow list and get history. The list RPC this builds on.
- dapr/proposals#77: event streaming, with a wider scope: lifecycle events for every API. The two are independent.

### Related issues and PRs

- dapr/dapr#11100: server-side status and created-time filters.
- dapr/durabletask-protobuf#66, dapr/durabletask-go#158 and #178, dapr/dapr#11233 and #11367: the filter messages, a summary of each instance in its metadata row, and the scan.
- dapr/components-contrib#4826: `state.WorkflowLister` for in-memory, MongoDB and PostgreSQL v2.

## Expectations and alternatives

### In scope

- Filters: runtime status (one or more, combined with OR), workflow name (exact match), instance ID prefix, created-time range, completed-time range, minimum and maximum duration. Different filters combine with AND.
- Paging with a continuation token.
- Index on in-memory, MongoDB, PostgreSQL v2 and CockroachDB v2 (which uses the PostgreSQL v2 store). Every other store with `KeysLike` gets the filters through the scan.
- A backfill for instances saved before the upgrade.

### Not in scope

- Filters on tags, custom status or input.
- A consistent snapshot. A list is not a snapshot, as with `ListInstanceIDs` today. An instance that changes status during a walk can be missed or returned twice.
- Counts and aggregations.

### Alternatives for the filters

Measured through daprd on 10,000 instances (about 320,000 rows), 1% RUNNING, time to get the first 100 matches:

| | Full walk (alternative 2) | Store index (proposed) |
|---|---|---|
| RUNNING, PostgreSQL | 10,000 rows read, 272 ms | 100 rows, 2.5 ms |
| RUNNING, MongoDB | 10,000 rows read, 330 ms | 100 rows, 1.3 ms |
| COMPLETED in a 1% created range, PostgreSQL | 10,000 rows, 247 ms | 99 rows, 4 ms |
| COMPLETED in a 1% created range, MongoDB | 10,000 rows, 330 ms | 99 rows, 12 ms |

| Option | How it works | Pros | Cons |
|---|---|---|---|
| 1. Client side (today) | List every ID, read each instance's metadata, filter in the client. | No change. | One call per instance. The cost users report in dapr/dapr#11100. |
| 2. Summary and full walk in daprd (dapr/dapr#11367) | Each save keeps a summary (status, times, name) in the metadata row. A filtered list reads every metadata row of the app and filters in daprd. | Works on every store with `KeysLike`. Small change. | A selective filter reads every instance: the cost grows with the total, not with the page. |
| 3. Index rows in daprd | Each save also writes an index row whose key holds the status and the times. A filtered list asks `KeysLike` for a key prefix. | Works on every store with `KeysLike`, with no contrib change. | One more row per instance, and a delete plus an insert on each status change. Time ranges only narrow by key prefix. Stores that page `KeysLike` by row ID can return an instance twice after a status change. |
| 4. Store index (proposed) | The store keeps the attributes next to the metadata row, in its own engine, and returns the matching keys through an optional interface, `state.WorkflowLister`. | On MongoDB and PostgreSQL v2, a page reads about a page of index entries. Real time ranges. The write is in the same transaction as the row. | Each store implements it. A store without it is served by option 2, at its cost. Some combinations of filters read the index entries of a whole range until the page is full. The in-memory store scans every instance. An instance whose order attribute changes during a walk can be missed or returned twice. |

### Trade-offs of the proposal

- Each save of a workflow metadata row writes the attributes too, whatever the flag: a row in a side table on PostgreSQL, a field on MongoDB, each with its own indexes, including one on status then created time.
- On PostgreSQL the foreign-key cascade makes the TTL cleanup slower. This cost applies whatever the flag.
- A store without `WorkflowLister` is served by the scan, at the scan's cost.
- MongoDB builds its indexes on the first list of each daprd process. Until they are ready, `ListInstances` uses the scan and logs the build error.
- The index holds the scope, name, status and times of each instance. Workflow payload encryption (dapr/dapr#11035) leaves these fields readable, and state store encryption never covered workflow state. If payload encryption ever seals the workflow name, the index must store a keyed hash of the name instead.
- A save whose attributes the store rejects does not update the index, and the save still succeeds. This happens with a malformed attribute, a name over 1024 bytes, or on PostgreSQL a name plus key over 2560 bytes. A new instance is then missing from lists served by the index, and an existing one keeps its previous attributes.

## Implementation Details

### Design

Protos, in `orchestrator_service.proto` of durabletask-protobuf. They are the messages of dapr/durabletask-protobuf#66, plus the `name` filter (field 8):

```proto
service TaskHubSidecarService {
  // ...
  // Lists workflow instances with their summaries, filtered by the server.
  rpc ListInstances (ListInstancesRequest) returns (ListInstancesResponse);
}

// ListInstancesFilter selects the instances that ListInstances returns. An
// instance matches when it matches all the fields that are set. Each time
// range includes its "from" time and excludes its "to" time.
message ListInstancesFilter {
  google.protobuf.Timestamp createdTimeFrom = 1;
  google.protobuf.Timestamp createdTimeTo = 2;
  repeated OrchestrationStatus runtimeStatus = 3;
  google.protobuf.Timestamp completedTimeFrom = 4;
  google.protobuf.Timestamp completedTimeTo = 5;
  // The duration of a finished instance is its completed time minus its
  // created time; of an instance that has not finished, now minus its created
  // time. ContinueAsNew resets the created time, so the duration covers the
  // current generation only. A zero duration is the same as unset.
  // minDuration includes its bound, maxDuration excludes it. A duration bound
  // needs runtimeStatus set to statuses that are all finished (COMPLETED,
  // FAILED, TERMINATED, CANCELED), or all not finished (PENDING, RUNNING,
  // SUSPENDED, STALLED, CONTINUED_AS_NEW).
  google.protobuf.Duration minDuration = 6;
  google.protobuf.Duration maxDuration = 7;
  // name, when set, matches the instances of this workflow name. A name that
  // is empty, over 1024 bytes or contains a NUL byte is rejected with
  // InvalidArgument.
  optional string name = 8;
}

message ListInstancesRequest {
  optional string continuationToken = 1;
  optional uint32 pageSize = 2;
  optional string instanceIdPrefix = 3;
  ListInstancesFilter filter = 4;
}

// WorkflowInstanceSummary has no inputs, outputs, custom status or failure
// details.
message WorkflowInstanceSummary {
  string instanceId = 1;
  string name = 2;
  OrchestrationStatus runtimeStatus = 3;
  google.protobuf.Timestamp createdTimestamp = 4;
  optional google.protobuf.Timestamp startedAt = 5;
  google.protobuf.Timestamp lastUpdatedTimestamp = 6;
  optional google.protobuf.Timestamp completedTimestamp = 7;
  optional string version = 8;
  string parentInstanceId = 9;
  optional string parentAppId = 10;
}

message ListInstancesResponse {
  repeated WorkflowInstanceSummary instances = 1;
  // continuationToken is null when there are no more pages. A page can have
  // fewer than pageSize instances while the token is not null.
  optional string continuationToken = 2;
}
```

In `backend_service.proto`, `BackendWorkflowStateMetadata` gains `optional BackendWorkflowSummary summary = 8`: the name, status and times of the instance at its last save, so that a list does not read each history.

How it works:

- On each save of an instance's metadata row, daprd passes the instance's name, status and times to the state store, in the same transaction, whatever the flag. A store with the index keeps them next to the row, with the duration of a finished instance (COMPLETED, FAILED, TERMINATED or CANCELED). The attributes never fail a save that is valid without them.
- A new optional state store interface, `state.WorkflowLister`, returns the keys that match a filter, one page at a time. daprd reads only those metadata rows, and checks each summary against the filter again, so a row that no longer matches after the index lookup is not returned.
- `ListInstances` reads the index when the flag is on, the store implements `WorkflowLister`, its indexes are ready and the backfill has completed. Otherwise it uses the scan, which derives the summary from the history for a row that has none.
- The continuation token records the path a list started on, index or scan, and the list stays on it until its last page. If that path is no longer available, for example because the flag was turned off, the request is rejected with FailedPrecondition and the client starts the list again.
- Both paths apply the same rules: a duration filter needs statuses that are all finished or all not finished, other requests are rejected with InvalidArgument, and neither returns the backfill instance.
- Only the workflow engine writes under an app's workflow keys, so no app can add instances to the list of another app: the state API rejects keys that contain `||`, which workflow keys use.
- The order of the instances is not defined. It differs between the index and the scan, and between stores, so clients must not depend on it.

### Backfill

The index lists only rows saved with attributes. After an upgrade no instance has them, and most have no summary either, so the summary must be derived from each instance's full history. Until the backfill completes, `ListInstances` uses the scan.

| Option | Verdict |
|---|---|
| CLI reindex: `dapr workflow reindex --app-id <app>` calls a new alpha RPC that walks the instances. | Works, but the operator must know to run it, and it needs a new RPC and a CLI release. |
| An internal actor with a reminder. | Works, but operators get no status, pause or retry, and relaunching it means deleting its state from the store by hand. |
| Each workflow writes its attributes when it next activates. | Rejected: an idle workflow never activates, so stuck instances are never listed. |
| A scheduler job per app. | Rejected: jobs have no target inside daprd. |
| A store migration. | Rejected: the store cannot derive the summary. |
| An internal workflow per app (recommended). | daprd runs it in process, as it runs the built-in workflow schedules. It walks the app's instances page by page, and each page is an activity that loads every instance and saves it unchanged, inside that instance's workflow actor turn. That writes the summary and the attributes, never changes an instance's history and never recreates a purged instance. |

With the recommended option:

- It starts when a workflow worker connects to daprd, only with `WorkflowsListIndex` on and a state store that implements `WorkflowLister`.
- Each app has one backfill, whatever the number of replicas. Its instance ID is `dapr-internal-listindex-backfill`, and its name and ID prefix are reserved, as for workflow schedules. Only daprd starts it.
- The instance is its own done marker: once COMPLETED, it never starts again.
- A FAILED or TERMINATED backfill stays that way, and `ListInstances` keeps using the scan, until an operator purges its instance ID. A worker that reconnects does not start it again. After the purge, daprd starts it again.
- Operators use the existing workflow APIs on its ID: Get shows progress, suspend and resume pause it, terminate stops it, and purge starts it again.
- It never shows in `ListInstances`, on either path, or in `ListInstanceIDs`, and retention and purge by filter skip it.
- It saves one instance at a time and never changes an instance's history. An instance whose history cannot be read is logged and skipped.
- No completion time is promised. Until it completes, lists are slower, not incomplete.

How the backfill pages, retries, handles stalled instances and enforces the reserved name belongs in the implementation PRs. This proposal does not go below this level.

### Feature lifecycle outline

- Preview feature `WorkflowsListIndex`, off by default. It only chooses the read path: off, `ListInstances` uses the scan. The attributes are written whatever the flag, so turning it on or off leaves nothing stale.
- Rollback to a daprd older than this feature: a row it saves keeps the index attributes of its last save by a newer daprd. The instance can be missing from a list served by the index, or out of order, until a newer daprd saves it again. A response never carries a stale status, because daprd checks each summary again. After upgrading again, purge the backfill instance to index those rows.
- During a rolling upgrade, the backfill can complete while an older daprd still saves instances. Turn the flag on once every daprd of the app runs a version that supports it, or purge the backfill instance after the rollout.
- There is no separate flag for the backfill.

### Acceptance Criteria

- For a filter on one attribute, and for instances that have not finished created before a time, a page reads about as many index entries as it returns, on MongoDB and PostgreSQL v2, at 10,000 and at 120,000 instances.
- Every filter works on every store with `KeysLike` through the scan, and returns the same instances as the index.
- After an upgrade, the backfill reaches COMPLETED over 120,000 instances, and the index then lists every instance whose history can be read and whose attributes the store accepts, including idle and stalled ones.
- The backfill resumes after a restart, never changes an instance's history, and runs once per app whatever the number of replicas.
- Saving a workflow with the attributes is not noticeably slower than without them, also while the backfill runs.
- CI runs the PostgreSQL v2 migration that adds the index on CockroachDB v2, and the MongoDB and PostgreSQL integration tests of the workflow list.

## Completion Checklist

- durabletask-protobuf and durabletask-go: the filter messages, the `name` filter, the duration rules and the instance summary, and comments that no longer say `ListInstances` reads every instance (dapr/durabletask-protobuf#66, dapr/durabletask-go#158 and #178).
- components-contrib: `state.WorkflowLister` for in-memory, MongoDB and PostgreSQL v2 (dapr/components-contrib#4826), with the duration, the instance ID prefix and the index on status then created time.
- dapr: the attribute writes, the flag, the list from the index, the scan as the other path, the path in the continuation token, and the backfill (dapr/dapr#11367).
- CockroachDB v2: a CI job in contrib, and a fix for its `Init`, which fails at migration 2 on main.
- Tests: contract tests in contrib, conformance, integration tests in dapr.
- SDKs and CLI: the filters in every SDK and in `dapr workflow list`.
- Docs: the flag, the stores with the index, the scan, and the backfill.
