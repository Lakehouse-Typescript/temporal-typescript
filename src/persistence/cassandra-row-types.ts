/**
 * Row types multiplexed into the Temporal `executions` table.
 *
 * Every row of a History shard lives in the single partition `shard_id`, and the clustering key
 * starts with `type, namespace_id, workflow_id, run_id`. Two kinds of rows can therefore only be
 * confused if they share a `type` AND a key space: a reader that restricts `type` and a real
 * Workflow key, or that scans `type` alone, sees both. The values below are persisted and must
 * never change; new row kinds must pick an unused value.
 *
 * Known collisions in already-persisted data (values kept for compatibility):
 *  - 1_000_000_004 was both the Workflow Query terminal outbox and the Activity pause state. Both
 *    are keyed by the real Workflow key at visibility 2000-01-01, and their `task_id`s (the outbox
 *    task ID and the scheduled event ID) can be equal, so a pause write could overwrite an
 *    undelivered query result. New query outbox rows are therefore written under
 *    `workflowQueryOutboxV2` (1_000_000_013); 1_000_000_004 keeps the long-lived pause rows, and the
 *    outbox only drains (reads and deletes, never writes) its legacy rows there. The two kinds are
 *    told apart by `task_encoding` ('json' versus 'activity-pause-json'), and readers of either
 *    kind skip the other's rows.
 *  - 1_000_000_005 is both the Workflow Query state row (real Workflow key) and the Activity request
 *    row (synthetic `__ts_activity_request_v1__:` Workflow IDs). Activity request readers scan that
 *    Workflow ID prefix, which a user Workflow ID could share, so they skip 'json' rows as well.
 *  - 1_000_000_002 and 1_000_000_003 are shared by outboxes that use sentinel namespace IDs and by
 *    Activity metadata keyed by real Workflow keys; the sentinel key spaces never overlap.
 *  - The Visibility projection outbox (1_000_000_003) kept every item of a shard in one sentinel
 *    lane keyed by record revision alone, so two Workflows at the same revision collided. Items are
 *    now written under `visibilityOutboxV2` (1_000_000_014), keyed by the real Workflow key and the
 *    revision; the sentinel lane keeps the shard's backfill marker and drains its legacy items.
 *  - The History task due-time index (1_000_000_015) uses its own sentinel namespace and separates
 *    transfer, outbound, and backfill rows into disjoint Workflow key lanes.
 * `assertCassandraRowTypesDistinct` (run at module load) enforces that any shared value is either
 * in disjoint key spaces or distinguished by disjoint encodings.
 */
export const CassandraRowType = {
  workflowExecution: 1,
  transferTask: 2,
  timerTask: 3,
  replicationTask: 4,
  visibilityTask: 6,
  historyTaskLookup: 1_000_000_001,
  matchingOutbox: 1_000_000_002,
  activityExecutionOptions: 1_000_000_002,
  visibilityOutbox: 1_000_000_003,
  scheduledActivityOptions: 1_000_000_003,
  /** Legacy Workflow Query terminal outbox: drained, never written (see above). */
  workflowQueryOutbox: 1_000_000_004,
  activityPause: 1_000_000_004,
  workflowQueryState: 1_000_000_005,
  activityRequest: 1_000_000_005,
  reportedProblems: 1_000_000_006,
  activityHeartbeat: 1_000_000_007,
  activityTaskToken: 1_000_000_008,
  workflowTimeSkipping: 1_000_000_010,
  archivedWorkflow: 1_000_000_011,
  archivedWorkflowEvent: 1_000_000_012,
  workflowQueryOutboxV2: 1_000_000_013,
  visibilityOutboxV2: 1_000_000_014,
  historyTaskDueIndex: 1_000_000_015,
  historyTaskLease: -1_000_000_002,
  callback: -1_000_000_004,
  callbackDue: -1_000_000_005,
  replicationOutbox: -1_000_000_006,
  replicationReceipt: -1_000_000_007,
  taskQueueUserDataSource: -1_000_000_008,
  inboundTaskQueueUserData: -1_000_000_009,
  chasmExecution: 2_000_000_100,
  chasmTaskId: 2_000_000_101,
  chasmTaskExecution: 2_000_000_102,
  chasmTaskDispatch: 2_000_000_103,
  chasmUpdateRequest: 2_000_000_104,
  chasmDeletionIndex: 2_000_000_105,
  chasmCurrentExecution: 2_000_000_106,
  chasmRetention: 2_000_000_107,
  chasmCreateRequest: 2_000_000_108,
  namespaceFailoverFence: 2_000_000_109,
} as const;

export type CassandraRowTypeName = keyof typeof CassandraRowType;

/**
 * Key space of a row kind: `workflow` rows use real Workflow keys, `sentinel:<uuid>` rows use a
 * fixed namespace ID, and `prefix:<text>` rows use real namespaces with synthetic Workflow IDs.
 * `encodings` lists every `task_encoding` the kind writes (empty when it does not use the column).
 */
interface RowKindSpec { keySpace: string; encodings: readonly string[] }

const workflowKeySpace = 'workflow';
export const CASSANDRA_WORKFLOW_QUERY_ENCODING = 'json';

const rowKindSpecs: Record<CassandraRowTypeName, RowKindSpec> = {
  workflowExecution: { keySpace: workflowKeySpace, encodings: [] },
  transferTask: { keySpace: 'sentinel:10000000-3000-f000-f000-000000000000', encodings: [] },
  timerTask: { keySpace: 'sentinel:10000000-4000-f000-f000-000000000000', encodings: [] },
  replicationTask: { keySpace: 'sentinel:10000000-5000-f000-f000-000000000000', encodings: [] },
  visibilityTask: { keySpace: 'sentinel:10000000-6000-f000-f000-000000000000', encodings: [] },
  historyTaskLookup: { keySpace: workflowKeySpace, encodings: ['json/plain'] },
  matchingOutbox: { keySpace: 'sentinel:10000000-9000-f000-f000-000000000000', encodings: ['json'] },
  activityExecutionOptions: { keySpace: workflowKeySpace, encodings: ['activity-execution-options'] },
  visibilityOutbox: { keySpace: 'sentinel:10000000-a000-f000-f000-000000000000', encodings: ['json'] },
  scheduledActivityOptions: { keySpace: workflowKeySpace, encodings: ['scheduled-activity-options'] },
  workflowQueryOutbox: { keySpace: workflowKeySpace, encodings: [CASSANDRA_WORKFLOW_QUERY_ENCODING] },
  activityPause: { keySpace: workflowKeySpace, encodings: ['activity-pause-json'] },
  workflowQueryState: { keySpace: workflowKeySpace, encodings: [CASSANDRA_WORKFLOW_QUERY_ENCODING] },
  activityRequest: {
    keySpace: 'prefix:__ts_activity_request_v1__:',
    encodings: ['activity-request-marker', 'activity-request-data'],
  },
  reportedProblems: { keySpace: workflowKeySpace, encodings: [] },
  activityHeartbeat: { keySpace: workflowKeySpace, encodings: ['activity-heartbeat-json'] },
  activityTaskToken: { keySpace: workflowKeySpace, encodings: [] },
  workflowTimeSkipping: { keySpace: workflowKeySpace, encodings: [] },
  archivedWorkflow: { keySpace: workflowKeySpace, encodings: [] },
  archivedWorkflowEvent: { keySpace: workflowKeySpace, encodings: [] },
  workflowQueryOutboxV2: { keySpace: workflowKeySpace, encodings: [CASSANDRA_WORKFLOW_QUERY_ENCODING] },
  visibilityOutboxV2: { keySpace: workflowKeySpace, encodings: ['json'] },
  historyTaskDueIndex: { keySpace: 'sentinel:10000000-d000-f000-f000-000000000000', encodings: ['json/plain'] },
  historyTaskLease: { keySpace: workflowKeySpace, encodings: ['json/plain'] },
  callback: { keySpace: workflowKeySpace, encodings: ['json/plain'] },
  callbackDue: { keySpace: workflowKeySpace, encodings: ['json/plain'] },
  replicationOutbox: { keySpace: 'sentinel:10000000-a000-f000-f000-000000000000', encodings: [] },
  replicationReceipt: { keySpace: 'sentinel:10000000-a000-f000-f000-000000000000', encodings: [] },
  taskQueueUserDataSource: { keySpace: 'sentinel:10000000-a000-f000-f000-000000000000', encodings: [] },
  inboundTaskQueueUserData: { keySpace: 'sentinel:10000000-a000-f000-f000-000000000000', encodings: [] },
  chasmExecution: { keySpace: workflowKeySpace, encodings: [] },
  chasmTaskId: { keySpace: workflowKeySpace, encodings: [] },
  chasmTaskExecution: { keySpace: workflowKeySpace, encodings: [] },
  chasmTaskDispatch: { keySpace: workflowKeySpace, encodings: [] },
  chasmUpdateRequest: { keySpace: workflowKeySpace, encodings: [] },
  chasmDeletionIndex: { keySpace: workflowKeySpace, encodings: [] },
  chasmCurrentExecution: { keySpace: workflowKeySpace, encodings: [] },
  chasmRetention: { keySpace: workflowKeySpace, encodings: [] },
  chasmCreateRequest: { keySpace: workflowKeySpace, encodings: [] },
  namespaceFailoverFence: { keySpace: workflowKeySpace, encodings: ['namespace-failover-fence-v1'] },
};

/** Synthetic-prefix rows can share Workflow IDs with real Workflows, so they overlap that key space. */
function keySpacesOverlap(left: string, right: string): boolean {
  if (left === right) return true;
  const isWorkflowLike = (space: string) => space === workflowKeySpace || space.startsWith('prefix:');
  return isWorkflowLike(left) && isWorkflowLike(right);
}

/**
 * Throws if two row kinds share a type value within overlapping key spaces without being
 * distinguishable by `task_encoding`. Exported for tests; also run once at module load.
 */
export function assertCassandraRowTypesDistinct(
  types: Readonly<Record<string, number>> = CassandraRowType,
  specs: Readonly<Record<string, RowKindSpec>> = rowKindSpecs,
): void {
  const names = Object.keys(types);
  for (let left = 0; left < names.length; left++) {
    for (let right = left + 1; right < names.length; right++) {
      const a = names[left]!;
      const b = names[right]!;
      if (types[a] !== types[b]) continue;
      const specA = specs[a];
      const specB = specs[b];
      if (!specA || !specB) throw new Error(`Cassandra row type ${types[a]} is shared by ${a} and ${b} without a key-space spec`);
      if (!keySpacesOverlap(specA.keySpace, specB.keySpace)) continue;
      const shared = specA.encodings.filter(encoding => specB.encodings.includes(encoding));
      if (specA.encodings.length === 0 || specB.encodings.length === 0 || shared.length > 0) {
        throw new Error(`Cassandra row type ${types[a]} is shared by ${a} and ${b} in overlapping key spaces ` +
          'without distinguishing task encodings');
      }
    }
  }
}

assertCassandraRowTypesDistinct();

/**
 * Encodings written by OTHER row kinds that share `name`'s type value and key space. Readers of
 * `name` skip rows carrying one of these encodings instead of failing on them.
 */
export function cassandraForeignRowEncodings(name: CassandraRowTypeName): ReadonlySet<string> {
  const own = rowKindSpecs[name];
  const foreign = new Set<string>();
  for (const [other, value] of Object.entries(CassandraRowType) as Array<[CassandraRowTypeName, number]>) {
    if (other === name || value !== CassandraRowType[name]) continue;
    const spec = rowKindSpecs[other];
    if (!keySpacesOverlap(own.keySpace, spec.keySpace)) continue;
    for (const encoding of spec.encodings) if (!own.encodings.includes(encoding)) foreign.add(encoding);
  }
  return foreign;
}
