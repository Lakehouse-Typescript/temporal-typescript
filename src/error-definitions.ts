export class CassandraHistoryTaskDueIndexRebuildError extends Error {
  constructor() {
    super('Cassandra History task due index was repaired and is rebuilding');
    this.name = 'CassandraHistoryTaskDueIndexRebuildError';
  }
}

export class CassandraNamespaceIdConflictError extends Error {
  constructor(
    readonly id: string,
    readonly existingName: string,
    readonly requestedName: string,
  ) {
    super(
      `Cassandra namespace ID ${id} is already assigned to ${existingName}`,
    );
    this.name = 'CassandraNamespaceIdConflictError';
  }
}

export class ChasmTaskLeaseLostError extends Error {
  constructor(taskId: string, workerId: string) {
    super(`CHASM task lease ${taskId} is no longer owned by ${workerId}`);
    this.name = 'ChasmTaskLeaseLostError';
  }
}

export class EnvironmentConfigError extends Error {
  constructor(
    readonly variable: string,
    message: string,
  ) {
    super(message);
    this.name = 'EnvironmentConfigError';
  }
}

export class HistoryShardOwnershipLostError extends Error {
  constructor(shardId: number, ownerId?: string) {
    super(
      ownerId
        ? `History shard ownership lost for shard ${shardId}; current owner is ${ownerId}`
        : `History shard ownership lost for shard ${shardId}`,
    );
    this.name = 'HistoryShardOwnershipLostError';
    this.shardId = shardId;
    this.ownerId = ownerId;
  }

  readonly shardId: number;
  readonly ownerId: string | undefined;
}

/**
 * Loads a package that only some deployments need (cloud SDKs for archival and worker providers). These packages are
 * `optionalDependencies`, so an installation with `npm install --omit=optional` lacks them; using a feature that needs
 * one then fails that operation with an error naming the package, instead of failing server startup.
 */
export class MissingOptionalPackageError extends Error {
  constructor(
    readonly packageName: string,
    feature: string,
    options: { cause?: unknown } = {},
  ) {
    super(
      `${feature} needs the optional package ${packageName}, which is not installed; run npm install ${packageName}`,
      options,
    );
    this.name = 'MissingOptionalPackageError';
  }
}

export class NamespaceConfigConflictError extends Error {
  constructor(
    readonly namespaceId: string,
    readonly expectedConfigVersion: number,
    readonly actualConfigVersion: number,
  ) {
    super(
      `Namespace ${namespaceId} changed from config version ${expectedConfigVersion} to ${actualConfigVersion} during update`,
    );
    this.name = 'NamespaceConfigConflictError';
  }
}

export class NamespaceFailoverFenceLostError extends Error {
  constructor(
    readonly namespaceId: string,
    readonly expectedFailoverVersion: number,
    readonly actualFailoverVersion: number | undefined,
  ) {
    super(
      `Namespace ${namespaceId} failover fence changed from ${expectedFailoverVersion} to ${actualFailoverVersion ?? 'missing'}`,
    );
    this.name = 'NamespaceFailoverFenceLostError';
  }
}

export class NamespaceFailoverPendingError extends Error {
  constructor(readonly namespaceId: string) {
    super(`Namespace ${namespaceId} has a failover in progress`);
    this.name = 'NamespaceFailoverPendingError';
  }
}

export class NamespaceProgressStoppedError extends Error {
  constructor(
    namespaceId: string,
    state: number,
    activeClusterName?: string,
    localClusterName?: string,
  ) {
    super(
      activeClusterName &&
        localClusterName &&
        activeClusterName !== localClusterName
        ? `Namespace ${namespaceId} is active on cluster ${activeClusterName}; cluster ${localClusterName} cannot make workflow progress`
        : state === 4
          ? `Namespace ${namespaceId} is soft-deleted and workflow progress is paused`
          : `Namespace ${namespaceId} is not available for workflow progress`,
    );
    this.name = 'NamespaceProgressStoppedError';
  }
}

export class NamespaceReplicationPendingError extends Error {
  constructor(namespaceId: string, pendingCount: number) {
    super(
      `Namespace ${namespaceId} has ${pendingCount} replication update${pendingCount === 1 ? '' : 's'} awaiting acknowledgement`,
    );
    this.name = 'NamespaceReplicationPendingError';
  }
}

export class NonPublicDestinationError extends Error {
  /** True when the destination could not be checked (DNS failure) rather than being found non-public. */
  readonly transient: boolean;

  constructor(message: string, options: { transient?: boolean } = {}) {
    super(message);
    this.name = 'NonPublicDestinationError';
    this.transient = options.transient ?? false;
  }
}

export class SearchAttributeTypeLimitExceededError extends Error {
  constructor(
    readonly attributeType: number,
    readonly limit: number,
  ) {
    super(
      `Search Attribute type ${attributeType} exceeds its limit of ${limit}`,
    );
    this.name = 'SearchAttributeTypeLimitExceededError';
  }
}

/**
 * Matching rejected a task snapshot as invalid (INVALID_ARGUMENT), so delivering the same revision again cannot
 * succeed. Outboxes retire that revision, keeping the error, instead of retrying it.
 */
export class UndeliverableMatchingSnapshotError extends Error {
  constructor(cause: unknown) {
    super(
      `Matching rejected the task snapshot: ${cause instanceof Error ? cause.message : String(cause)}`,
      { cause },
    );
    this.name = 'UndeliverableMatchingSnapshotError';
  }
}

export class VisibilityQueryError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'VisibilityQueryError';
  }
}

export class WorkflowHistoryConflictError extends Error {
  constructor(
    readonly expectedEventId: number,
    readonly actualEventId: number,
  ) {
    super('Workflow history changed while the operation was being committed');
    this.name = 'WorkflowHistoryConflictError';
  }
}

export class WorkflowTaskCompletionBufferLostError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WorkflowTaskCompletionBufferLostError';
  }
}

export class WorkflowTaskCompletionBufferSizeExceededError extends Error {
  constructor() {
    super(
      'workflow task completion buffer size exceeds the per-workflow limit',
    );
    this.name = 'WorkflowTaskCompletionBufferSizeExceededError';
  }
}

export class WorkflowTaskCompletionInvalidPageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WorkflowTaskCompletionInvalidPageError';
  }
}
