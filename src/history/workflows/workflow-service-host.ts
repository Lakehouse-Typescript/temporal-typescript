/**
 * The view of TemporalWorkflowService that its components (./*.ts in this directory) use. Each component declares
 * the subset it needs as a Pick of this interface and receives the service itself as its host
 * (workflowServiceHost), so every member is the service's own member, read at call time: state is never copied,
 * and a call to another component's member goes through the service's delegating method.
 *
 * Invariants: every member is typed by indexed access on TemporalWorkflowService, so the view cannot drift from the
 * class; the cast in workflowServiceHost only exposes private members. Members marked readonly are not assigned by
 * components; the others (timers' in-flight checks, cursors, counters) are written through the host.
 *
 * Assumptions shared by all components: History writes use optimistic concurrency (a commit names the expected next
 * event ID or the leased task, and the store rejects it when the workflow moved), so components re-read and retry or
 * fail instead of locking; workflow-scoped RPCs reach them after routedOperation forwarded the request to the owner of
 * the workflow's History shard, which is what makes the service's per-workflow in-memory state (speculative tasks,
 * Update states, query waiters) authoritative.
 */
import type { TemporalWorkflowService } from '../workflow-service.js';

export interface WorkflowServiceHost {
  // State and configuration owned by TemporalWorkflowService.
  readonly asyncStore: TemporalWorkflowService['asyncStore'];
  readonly workflowTaskCompletionPagination: TemporalWorkflowService['workflowTaskCompletionPagination'];
  readonly workerDeploymentRoutingInfoCache: TemporalWorkflowService['workerDeploymentRoutingInfoCache'];
  readonly queryWaiters: TemporalWorkflowService['queryWaiters'];
  chasmExecutionTaskRefresher: TemporalWorkflowService['chasmExecutionTaskRefresher'];
  readonly workflowUpdates: TemporalWorkflowService['workflowUpdates'];
  readonly workflowUpdateAdmissionQueues: TemporalWorkflowService['workflowUpdateAdmissionQueues'];
  workflowUpdateRecoveryCheck: TemporalWorkflowService['workflowUpdateRecoveryCheck'];
  workflowUpdateRecoveryClosed: TemporalWorkflowService['workflowUpdateRecoveryClosed'];
  workerHeartbeatCleanupCheck: TemporalWorkflowService['workerHeartbeatCleanupCheck'];
  workerHeartbeatCleanupClosed: TemporalWorkflowService['workerHeartbeatCleanupClosed'];
  workerHeartbeatCleanupNamespaceCursor: TemporalWorkflowService['workerHeartbeatCleanupNamespaceCursor'];
  workerHeartbeatLeaseCheck: TemporalWorkflowService['workerHeartbeatLeaseCheck'];
  workerHeartbeatLeaseClosed: TemporalWorkflowService['workerHeartbeatLeaseClosed'];
  readonly workflowUpdateRecoveredRanges: TemporalWorkflowService['workflowUpdateRecoveredRanges'];
  workflowRetentionCursor: TemporalWorkflowService['workflowRetentionCursor'];
  readonly speculativeWorkflowTasks: TemporalWorkflowService['speculativeWorkflowTasks'];
  readonly speculativeWorkflowTaskLeases: TemporalWorkflowService['speculativeWorkflowTaskLeases'];
  readonly speculativeWorkflowTaskLeaseTokensByWorkflow:
    TemporalWorkflowService['speculativeWorkflowTaskLeaseTokensByWorkflow'];
  readonly workflowWrites: TemporalWorkflowService['workflowWrites'];
  readonly speculativeWorkflowTaskLeaseTimers: TemporalWorkflowService['speculativeWorkflowTaskLeaseTimers'];
  readonly matchingWorkerPollGenerations: TemporalWorkflowService['matchingWorkerPollGenerations'];
  readonly activeMatchingWorkerPolls: TemporalWorkflowService['activeMatchingWorkerPolls'];
  readonly matchingService: TemporalWorkflowService['matchingService'];
  readonly schedules: TemporalWorkflowService['schedules'];
  readonly archival: TemporalWorkflowService['archival'];
  readonly timeSkipping: TemporalWorkflowService['timeSkipping'];
  readonly workflowRules: TemporalWorkflowService['workflowRules'];
  readonly nexus: TemporalWorkflowService['nexus'];
  readonly callbacks: TemporalWorkflowService['callbacks'];
  readonly deployments: TemporalWorkflowService['deployments'];
  readonly versioningRules: TemporalWorkflowService['versioningRules'];
  readonly pollerScalingController: TemporalWorkflowService['pollerScalingController'];
  readonly sessionWorkerHeartbeatTimeoutMs: TemporalWorkflowService['sessionWorkerHeartbeatTimeoutMs'];
  readonly historyPageMaxBytes: TemporalWorkflowService['historyPageMaxBytes'];
  readonly historyPageMaxEvents: TemporalWorkflowService['historyPageMaxEvents'];
  nexusExternalDispatches: TemporalWorkflowService['nexusExternalDispatches'];
  workerControllerTaskAddedHandler: TemporalWorkflowService['workerControllerTaskAddedHandler'];
  activityChasmCoordinator: TemporalWorkflowService['activityChasmCoordinator'];
  readonly pollTimeoutMs: TemporalWorkflowService['pollTimeoutMs'];
  readonly clusterName: TemporalWorkflowService['clusterName'];
  readonly initialFailoverVersion: TemporalWorkflowService['initialFailoverVersion'];
  readonly failoverVersionIncrement: TemporalWorkflowService['failoverVersionIncrement'];
  readonly workflowUpdateLimitProvider: TemporalWorkflowService['workflowUpdateLimitProvider'];
  readonly matchingClient: TemporalWorkflowService['matchingClient'];
  readonly historyClient: TemporalWorkflowService['historyClient'];
  readonly matchingTaskQueue: TemporalWorkflowService['matchingTaskQueue'];
  readonly clusterRuntimeInfo: TemporalWorkflowService['clusterRuntimeInfo'];
  readonly enableTestServiceTimeSkipping: TemporalWorkflowService['enableTestServiceTimeSkipping'];
  readonly enableSingleSessionWorkers: TemporalWorkflowService['enableSingleSessionWorkers'];
  readonly enableMultiSessionWorkers: TemporalWorkflowService['enableMultiSessionWorkers'];
  readonly nexusCircuitBreaker: TemporalWorkflowService['nexusCircuitBreaker'];
  readonly workflowTaskCompletionPaginationConfigProvider: TemporalWorkflowService['workflowTaskCompletionPaginationConfigProvider'];
  readonly visibilityReader: TemporalWorkflowService['visibilityReader'];
  readonly prometheusMetrics: TemporalWorkflowService['prometheusMetrics'];
  readonly businessIdReuseLimiter: TemporalWorkflowService['businessIdReuseLimiter'];

  // Implemented by TemporalWorkflowService.
  readonly routedOperation: TemporalWorkflowService['routedOperation'];

  // Implemented by InternalHistoryRpcs (./internal-history-rpcs.ts); the service delegates.
  readonly resetQueuedBadBinaryWorkflowTasks: TemporalWorkflowService['resetQueuedBadBinaryWorkflowTasks'];
  readonly clearStaleStickyWorkflowTasksAsync: TemporalWorkflowService['clearStaleStickyWorkflowTasksAsync'];

  // Implemented by WorkerRegistry (./workers.ts); the service delegates.
  readonly workerSessionInfoForPollRequest: TemporalWorkflowService['workerSessionInfoForPollRequest'];
  readonly workflowTaskSessionInfo: TemporalWorkflowService['workflowTaskSessionInfo'];
  readonly workflowSessionBinding: TemporalWorkflowService['workflowSessionBinding'];
  readonly workflowSessionInfoAtHistoryPoint: TemporalWorkflowService['workflowSessionInfoAtHistoryPoint'];
  readonly inheritedSessionWorkerLossTimeout: TemporalWorkflowService['inheritedSessionWorkerLossTimeout'];
  readonly workerCanStartWorkflowSessionTask: TemporalWorkflowService['workerCanStartWorkflowSessionTask'];
  readonly workerCanStartSessionActivity: TemporalWorkflowService['workerCanStartSessionActivity'];
  readonly activitySessionWorkerQueue: TemporalWorkflowService['activitySessionWorkerQueue'];
  readonly workflowSessionActivityScheduledEventIds: TemporalWorkflowService['workflowSessionActivityScheduledEventIds'];
  readonly sessionWorkerActivityState: TemporalWorkflowService['sessionWorkerActivityState'];
  readonly processSessionWorkerLossTimeout: TemporalWorkflowService['processSessionWorkerLossTimeout'];
  readonly workerHeartbeatInfo: TemporalWorkflowService['workerHeartbeatInfo'];
  readonly getActiveWorkerHeartbeat: TemporalWorkflowService['getActiveWorkerHeartbeat'];

  // Implemented by WorkerVersioningDispatch (./worker-versioning.ts); the service delegates.
  readonly assertWorkerVersioningWorkflowApisEnabled: TemporalWorkflowService['assertWorkerVersioningWorkflowApisEnabled'];
  readonly workerDeploymentTargetFromValue: TemporalWorkflowService['workerDeploymentTargetFromValue'];
  readonly workerDeploymentVersionTargetFromOverride: TemporalWorkflowService['workerDeploymentVersionTargetFromOverride'];
  readonly workflowOptionsWithCurrentPinnedVersionAsync: TemporalWorkflowService['workflowOptionsWithCurrentPinnedVersionAsync'];
  readonly validateWorkerDeploymentVersionOverrideAsync: TemporalWorkflowService['validateWorkerDeploymentVersionOverrideAsync'];
  readonly reactivateWorkerDeploymentVersionAsync: TemporalWorkflowService['reactivateWorkerDeploymentVersionAsync'];
  readonly workflowVersioningState: TemporalWorkflowService['workflowVersioningState'];
  readonly deploymentVersionPollsTaskQueueAsync: TemporalWorkflowService['deploymentVersionPollsTaskQueueAsync'];
  readonly deploymentHasTaskQueuePollerAsync: TemporalWorkflowService['deploymentHasTaskQueuePollerAsync'];
  readonly workerDeploymentRoutingInfoFromMatchingAsync: TemporalWorkflowService['workerDeploymentRoutingInfoFromMatchingAsync'];
  readonly workflowDeploymentTargetAsync: TemporalWorkflowService['workflowDeploymentTargetAsync'];
  readonly canWorkerLeaseTaskAsync: TemporalWorkflowService['canWorkerLeaseTaskAsync'];
  readonly workflowExecutionVersioningInfo: TemporalWorkflowService['workflowExecutionVersioningInfo'];
  readonly workflowVersioningInheritance: TemporalWorkflowService['workflowVersioningInheritance'];
  readonly workflowTaskDispatchRevisionNumberAsync: TemporalWorkflowService['workflowTaskDispatchRevisionNumberAsync'];
  readonly workflowTaskDispatchVersioningTransitionAsync: TemporalWorkflowService['workflowTaskDispatchVersioningTransitionAsync'];
  readonly sameWorkerDeploymentTarget: TemporalWorkflowService['sameWorkerDeploymentTarget'];

  // Implemented by ChildWorkflows (./child-workflows.ts); the service delegates.
  readonly startChildWorkflowFromProcessor: TemporalWorkflowService['startChildWorkflowFromProcessor'];
  readonly externalWorkflowFromProcessor: TemporalWorkflowService['externalWorkflowFromProcessor'];
  readonly terminateWorkflowFromProcessor: TemporalWorkflowService['terminateWorkflowFromProcessor'];
  readonly recordChildCompletionFromProcessor: TemporalWorkflowService['recordChildCompletionFromProcessor'];
  readonly processChildStartTask: TemporalWorkflowService['processChildStartTask'];
  readonly processChildCloseTask: TemporalWorkflowService['processChildCloseTask'];
  readonly processParentCloseTask: TemporalWorkflowService['processParentCloseTask'];
  readonly processExternalWorkflowTask: TemporalWorkflowService['processExternalWorkflowTask'];
  readonly pendingChildExecutions: TemporalWorkflowService['pendingChildExecutions'];
  readonly pendingChildStartTasks: TemporalWorkflowService['pendingChildStartTasks'];
  readonly childCloseTasks: TemporalWorkflowService['childCloseTasks'];
  readonly parentCloseTasks: TemporalWorkflowService['parentCloseTasks'];

  // Implemented by TimeoutProcessor (./timeouts.ts); the service delegates.
  readonly processTimeoutTask: TemporalWorkflowService['processTimeoutTask'];
  readonly processActivityTimeout: TemporalWorkflowService['processActivityTimeout'];
  readonly activityTimeoutTasksAsync: TemporalWorkflowService['activityTimeoutTasksAsync'];

  // Implemented by StandaloneActivities (./standalone-activities.ts); the service delegates.
  readonly preferredChasmActivityExecution: TemporalWorkflowService['preferredChasmActivityExecution'];
  readonly isChasmActivityClosed: TemporalWorkflowService['isChasmActivityClosed'];
  readonly activityExecutionListInfos: TemporalWorkflowService['activityExecutionListInfos'];
  readonly standaloneActivityWorkflowId: TemporalWorkflowService['standaloneActivityWorkflowId'];
  readonly getStandaloneActivityAsync: TemporalWorkflowService['getStandaloneActivityAsync'];
  readonly getStandaloneActivityRecordAsync: TemporalWorkflowService['getStandaloneActivityRecordAsync'];
  readonly latestStandaloneActivitySchedule: TemporalWorkflowService['latestStandaloneActivitySchedule'];

  // Implemented by StandaloneNexusOperations (./standalone-nexus-operations.ts); the service delegates.
  readonly standaloneNexusWorkflowId: TemporalWorkflowService['standaloneNexusWorkflowId'];
  readonly standaloneNexusOperationId: TemporalWorkflowService['standaloneNexusOperationId'];

  // Implemented by StandaloneExecutionQueries (./standalone-execution-queries.ts); the service delegates.
  readonly parseNexusOperationVisibilityQuery: TemporalWorkflowService['parseNexusOperationVisibilityQuery'];
  readonly parseNexusOperationCountQueryAsync: TemporalWorkflowService['parseNexusOperationCountQueryAsync'];
  readonly nexusOperationExecutionStatusGroupValue: TemporalWorkflowService['nexusOperationExecutionStatusGroupValue'];
  readonly nexusOperationExecutionPageQuery: TemporalWorkflowService['nexusOperationExecutionPageQuery'];
  readonly nexusOperationExecutionQueryValue: TemporalWorkflowService['nexusOperationExecutionQueryValue'];
  readonly nexusOperationExecutionStatusName: TemporalWorkflowService['nexusOperationExecutionStatusName'];
  readonly parseActivityExecutionVisibilityQuery: TemporalWorkflowService['parseActivityExecutionVisibilityQuery'];
  readonly parseActivityExecutionCountQueryAsync: TemporalWorkflowService['parseActivityExecutionCountQueryAsync'];
  readonly activityExecutionQueryNeedsHistory: TemporalWorkflowService['activityExecutionQueryNeedsHistory'];
  readonly activityExecutionQueryHasLocalPredicate: TemporalWorkflowService['activityExecutionQueryHasLocalPredicate'];
  readonly isActivityExecutionQueryAttribute: TemporalWorkflowService['isActivityExecutionQueryAttribute'];
  readonly activityExecutionPageQuery: TemporalWorkflowService['activityExecutionPageQuery'];
  readonly activityExecutionStoreQueryMatchSets: TemporalWorkflowService['activityExecutionStoreQueryMatchSets'];
  readonly activityExecutionQueryResults: TemporalWorkflowService['activityExecutionQueryResults'];
  readonly standaloneExecutionQueryResults: TemporalWorkflowService['standaloneExecutionQueryResults'];
  readonly standaloneExecutionQueryCount: TemporalWorkflowService['standaloneExecutionQueryCount'];
  readonly standaloneExecutionQueryGroupCounts: TemporalWorkflowService['standaloneExecutionQueryGroupCounts'];
  readonly standaloneExecutionQueryPage: TemporalWorkflowService['standaloneExecutionQueryPage'];
  readonly standaloneExecutionQueryMatches: TemporalWorkflowService['standaloneExecutionQueryMatches'];
  readonly activityExecutionQueryPage: TemporalWorkflowService['activityExecutionQueryPage'];
  readonly activityExecutionQueryCount: TemporalWorkflowService['activityExecutionQueryCount'];
  readonly activityExecutionVisibilityQueryMatches: TemporalWorkflowService['activityExecutionVisibilityQueryMatches'];
  readonly activityExecutionQueryValue: TemporalWorkflowService['activityExecutionQueryValue'];
  readonly activityExecutionStatusName: TemporalWorkflowService['activityExecutionStatusName'];
  readonly activityExecutionStatusGroupValue: TemporalWorkflowService['activityExecutionStatusGroupValue'];
  readonly compareStandaloneExecutionQueryResults: TemporalWorkflowService['compareStandaloneExecutionQueryResults'];
  readonly activityExecutionRecordKey: TemporalWorkflowService['activityExecutionRecordKey'];

  // Implemented by ActivityState (./activity-state.ts); the service delegates.
  readonly retainedActivityExecutionState: TemporalWorkflowService['retainedActivityExecutionState'];
  readonly activityAttemptIsRunning: TemporalWorkflowService['activityAttemptIsRunning'];
  readonly activityAttemptIsRunningAsync: TemporalWorkflowService['activityAttemptIsRunningAsync'];
  readonly activityCancelRequested: TemporalWorkflowService['activityCancelRequested'];
  readonly workerCommandTaskForActivity: TemporalWorkflowService['workerCommandTaskForActivity'];
  readonly cancelActivityWorkerCommandEnabled: TemporalWorkflowService['cancelActivityWorkerCommandEnabled'];
  readonly workflowCloseActivityWorkerCommandTasks: TemporalWorkflowService['workflowCloseActivityWorkerCommandTasks'];
  readonly activityPauseRequested: TemporalWorkflowService['activityPauseRequested'];
  readonly activityRetryStateAfter: TemporalWorkflowService['activityRetryStateAfter'];
  readonly activityOptionsForAsync: TemporalWorkflowService['activityOptionsForAsync'];
  readonly activityRetryPolicyWithDefaults: TemporalWorkflowService['activityRetryPolicyWithDefaults'];
  readonly workflowRetryPolicyWithDefaults: TemporalWorkflowService['workflowRetryPolicyWithDefaults'];
  readonly originalActivityOptionsFor: TemporalWorkflowService['originalActivityOptionsFor'];
  readonly latestActivityStart: TemporalWorkflowService['latestActivityStart'];
  readonly activityRetryDelay: TemporalWorkflowService['activityRetryDelay'];
  readonly activityRetryPlan: TemporalWorkflowService['activityRetryPlan'];
  readonly workflowRetryDelay: TemporalWorkflowService['workflowRetryDelay'];
  readonly activityLeaseDuration: TemporalWorkflowService['activityLeaseDuration'];
  readonly pendingActivities: TemporalWorkflowService['pendingActivities'];
  readonly pendingActivitiesAsync: TemporalWorkflowService['pendingActivitiesAsync'];
  readonly scheduledActivityExecutionState: TemporalWorkflowService['scheduledActivityExecutionState'];
  readonly pendingActivitiesWithPauses: TemporalWorkflowService['pendingActivitiesWithPauses'];

  // Implemented by ActivityOperations (./activity-operations.ts); the service delegates.
  readonly clearPendingActivityResetMutation: TemporalWorkflowService['clearPendingActivityResetMutation'];
  readonly applyStandaloneActivityResetAsync: TemporalWorkflowService['applyStandaloneActivityResetAsync'];
  readonly workflowActivityResetTasksAsync: TemporalWorkflowService['workflowActivityResetTasksAsync'];

  // Implemented by ActivityTasks (./activity-tasks.ts); the service delegates.
  readonly eagerActivityTaskResponses: TemporalWorkflowService['eagerActivityTaskResponses'];
  readonly buildActivityTaskStartedEventAsync: TemporalWorkflowService['buildActivityTaskStartedEventAsync'];
  readonly activityTaskPollResponse: TemporalWorkflowService['activityTaskPollResponse'];
  readonly activityStartedEventFromExecutionState: TemporalWorkflowService['activityStartedEventFromExecutionState'];
  readonly pollActivityTaskQueue: TemporalWorkflowService['pollActivityTaskQueue'];
  readonly removeChasmActivityMatchingTask: TemporalWorkflowService['removeChasmActivityMatchingTask'];

  // Implemented by Namespaces (./namespaces.ts); the service delegates.
  readonly requireNamespaceByIdAsync: TemporalWorkflowService['requireNamespaceByIdAsync'];
  readonly searchAttributeValueSizeLimitForNamespace: TemporalWorkflowService['searchAttributeValueSizeLimitForNamespace'];
  readonly autoResetPointsLimitForNamespace: TemporalWorkflowService['autoResetPointsLimitForNamespace'];
  readonly searchAttributeProjectionLimitsForNamespaceId: TemporalWorkflowService['searchAttributeProjectionLimitsForNamespaceId'];
  readonly namespaceCapabilitiesForNamespace: TemporalWorkflowService['namespaceCapabilitiesForNamespace'];
  readonly validateSearchAttributePayloads: TemporalWorkflowService['validateSearchAttributePayloads'];
  readonly mapSearchAttributePayloads: TemporalWorkflowService['mapSearchAttributePayloads'];
  readonly getNamespaceAsync: TemporalWorkflowService['getNamespaceAsync'];
  readonly assertRequestTaskNamespace: TemporalWorkflowService['assertRequestTaskNamespace'];

  // Implemented by WorkflowStarts (./workflow-start.ts); the service delegates.
  readonly validateRequestLinks: TemporalWorkflowService['validateRequestLinks'];
  readonly validateWorkflowUpdateCallbacks: TemporalWorkflowService['validateWorkflowUpdateCallbacks'];
  readonly ensureWorkflowUpdateId: TemporalWorkflowService['ensureWorkflowUpdateId'];
  readonly startWorkflowExecution: TemporalWorkflowService['startWorkflowExecution'];
  readonly reserveWorkflowBusinessIdReuse: TemporalWorkflowService['reserveWorkflowBusinessIdReuse'];
  readonly workflowSignalLink: TemporalWorkflowService['workflowSignalLink'];
  readonly executionAlreadyStartedError: TemporalWorkflowService['executionAlreadyStartedError'];
  readonly workflowCronSuccessor: TemporalWorkflowService['workflowCronSuccessor'];
  readonly workflowRetryPlan: TemporalWorkflowService['workflowRetryPlan'];
  readonly continueAsNewPlan: TemporalWorkflowService['continueAsNewPlan'];

  // Implemented by WorkflowTaskDispatch (./workflow-task-dispatch.ts); the service delegates.
  readonly returnWorkflowTaskForCompletedWorker: TemporalWorkflowService['returnWorkflowTaskForCompletedWorker'];
  readonly workflowTaskPollResponse: TemporalWorkflowService['workflowTaskPollResponse'];
  readonly buildWorkflowTaskStartedEventAsync: TemporalWorkflowService['buildWorkflowTaskStartedEventAsync'];
  readonly pollWorkflowTaskQueue: TemporalWorkflowService['pollWorkflowTaskQueue'];
  readonly pollNexusTaskQueue: TemporalWorkflowService['pollNexusTaskQueue'];
  readonly waitForTask: TemporalWorkflowService['waitForTask'];
  readonly workerPollCancellation: TemporalWorkflowService['workerPollCancellation'];
  readonly cancelWorkerPolls: TemporalWorkflowService['cancelWorkerPolls'];
  readonly matchingServiceError: TemporalWorkflowService['matchingServiceError'];
  readonly historyServiceError: TemporalWorkflowService['historyServiceError'];

  // Implemented by HistoryReads (./history-reads.ts); the service delegates.
  readonly boundedHistoryPage: TemporalWorkflowService['boundedHistoryPage'];

  // Implemented by SpeculativeWorkflowTasks (./speculative-workflow-tasks.ts); the service delegates.
  readonly enqueueSpeculativeWorkflowTask: TemporalWorkflowService['enqueueSpeculativeWorkflowTask'];
  readonly takeSpeculativeWorkflowTask: TemporalWorkflowService['takeSpeculativeWorkflowTask'];
  readonly restoreSpeculativeWorkflowTaskLease: TemporalWorkflowService['restoreSpeculativeWorkflowTaskLease'];
  readonly failSpeculativeWorkflowTask: TemporalWorkflowService['failSpeculativeWorkflowTask'];
  readonly removeSpeculativeWorkflowTask: TemporalWorkflowService['removeSpeculativeWorkflowTask'];
  readonly speculativeWorkflowTaskFor: TemporalWorkflowService['speculativeWorkflowTaskFor'];
  readonly leaseSpeculativeWorkflowTask: TemporalWorkflowService['leaseSpeculativeWorkflowTask'];
  readonly releaseSpeculativeWorkflowTask: TemporalWorkflowService['releaseSpeculativeWorkflowTask'];
  readonly clearWorkflowUpdateDelivery: TemporalWorkflowService['clearWorkflowUpdateDelivery'];
  readonly routeSpeculativeWorkflowTaskToken: TemporalWorkflowService['routeSpeculativeWorkflowTaskToken'];

  // Implemented by WorkflowTaskCompletion (./workflow-task-completion.ts); the service delegates.
  readonly reportedProblemsForWorkflowTask: TemporalWorkflowService['reportedProblemsForWorkflowTask'];
  readonly workflowTaskAttemptsSinceLastSuccessAfterProblem: TemporalWorkflowService['workflowTaskAttemptsSinceLastSuccessAfterProblem'];

  // Implemented by WorkflowCommands (./workflow-commands.ts); the service delegates.
  readonly applyCommand: TemporalWorkflowService['applyCommand'];

  // Implemented by WorkflowControl (./workflow-control.ts); the service delegates.
  readonly signalWorkflowExecution: TemporalWorkflowService['signalWorkflowExecution'];
  readonly requestCancelWorkflowExecution: TemporalWorkflowService['requestCancelWorkflowExecution'];
  readonly resetWorkflowExecution: TemporalWorkflowService['resetWorkflowExecution'];

  // Implemented by WorkflowVisibility (./workflow-visibility.ts); the service delegates.
  readonly workflowRecordListInfos: TemporalWorkflowService['workflowRecordListInfos'];
  readonly visibilityListPageState: TemporalWorkflowService['visibilityListPageState'];
  readonly pendingNexusOperations: TemporalWorkflowService['pendingNexusOperations'];
  readonly listVisibilityWorkflowsPage: TemporalWorkflowService['listVisibilityWorkflowsPage'];
  readonly listVisibilityWorkflows: TemporalWorkflowService['listVisibilityWorkflows'];
  readonly countVisibilityWorkflows: TemporalWorkflowService['countVisibilityWorkflows'];
  readonly countVisibilityWorkflowsByStatus: TemporalWorkflowService['countVisibilityWorkflowsByStatus'];
  readonly countVisibilityWorkflowsBySearchAttribute: TemporalWorkflowService['countVisibilityWorkflowsBySearchAttribute'];
  readonly workflowExecutionInfo: TemporalWorkflowService['workflowExecutionInfo'];
  readonly parseVisibilityQueryWithAttributes: TemporalWorkflowService['parseVisibilityQueryWithAttributes'];
  readonly countGroupByIndex: TemporalWorkflowService['countGroupByIndex'];

  // Implemented by TaskQueues (./task-queues.ts); the service delegates.
  readonly workerBuildIdPollOptions: TemporalWorkflowService['workerBuildIdPollOptions'];
  readonly observeWorkerBuildIdPoller: TemporalWorkflowService['observeWorkerBuildIdPoller'];
  readonly observeTaskQueuePoller: TemporalWorkflowService['observeTaskQueuePoller'];
  readonly pollerScalingDecision: TemporalWorkflowService['pollerScalingDecision'];
  readonly withPollerScalingDecision: TemporalWorkflowService['withPollerScalingDecision'];

  // Implemented by WorkflowUpdates (./workflow-updates.ts); the service delegates.
  readonly updateWorkflowExecution: TemporalWorkflowService['updateWorkflowExecution'];
  readonly updateWaitStage: TemporalWorkflowService['updateWaitStage'];
  readonly workflowUpdateKey: TemporalWorkflowService['workflowUpdateKey'];
  readonly snapshotWorkflowUpdates: TemporalWorkflowService['snapshotWorkflowUpdates'];
  readonly restoreWorkflowUpdates: TemporalWorkflowService['restoreWorkflowUpdates'];
  readonly commitWorkflowUpdateStates: TemporalWorkflowService['commitWorkflowUpdateStates'];
  readonly checkWorkflowUpdateAdmissionLimits: TemporalWorkflowService['checkWorkflowUpdateAdmissionLimits'];
  readonly workflowTaskContinueAsNewReasons: TemporalWorkflowService['workflowTaskContinueAsNewReasons'];
  readonly pendingWorkflowUpdateMessages: TemporalWorkflowService['pendingWorkflowUpdateMessages'];
  readonly applyWorkflowUpdateMessages: TemporalWorkflowService['applyWorkflowUpdateMessages'];
  readonly hasWorkflowUpdateAfterStartedTask: TemporalWorkflowService['hasWorkflowUpdateAfterStartedTask'];
  readonly rejectUnprocessedWorkflowUpdates: TemporalWorkflowService['rejectUnprocessedWorkflowUpdates'];
  readonly discardWorkflowUpdateCallbackDeliveries: TemporalWorkflowService['discardWorkflowUpdateCallbackDeliveries'];
  readonly hasUnprocessedWorkflowUpdateForTask: TemporalWorkflowService['hasUnprocessedWorkflowUpdateForTask'];
  readonly discardUnacceptedWorkflowUpdates: TemporalWorkflowService['discardUnacceptedWorkflowUpdates'];

  // Implemented by WorkflowQueries (./workflow-queries.ts); the service delegates.
  readonly completeQueryTask: TemporalWorkflowService['completeQueryTask'];
  readonly resolveWorkflowQueryCompletions: TemporalWorkflowService['resolveWorkflowQueryCompletions'];

  // Implemented by ExecutionLookup (./execution-lookup.ts); the service delegates.
  readonly requiredTaskStartTransaction: TemporalWorkflowService['requiredTaskStartTransaction'];
  readonly requiredAsyncTaskStartTransaction: TemporalWorkflowService['requiredAsyncTaskStartTransaction'];
  readonly taskStartTransactionHistoryView: TemporalWorkflowService['taskStartTransactionHistoryView'];
  readonly workflowExecutionKey: TemporalWorkflowService['workflowExecutionKey'];
  readonly resolveExecutionAsync: TemporalWorkflowService['resolveExecutionAsync'];
  readonly key: TemporalWorkflowService['key'];
  readonly assertWorkflowShardOwnership: TemporalWorkflowService['assertWorkflowShardOwnership'];
  readonly workflowTaskTimeoutFromHistory: TemporalWorkflowService['workflowTaskTimeoutFromHistory'];
  readonly workflowTaskHistoryView: TemporalWorkflowService['workflowTaskHistoryView'];
  readonly workflowTaskHistoryPage: TemporalWorkflowService['workflowTaskHistoryPage'];
  readonly workflowTaskScheduledEventFromHistory: TemporalWorkflowService['workflowTaskScheduledEventFromHistory'];
  readonly workflowTaskScheduledEvent: TemporalWorkflowService['workflowTaskScheduledEvent'];
  readonly workflowEventTime: TemporalWorkflowService['workflowEventTime'];
  readonly nextWorkflowTask: TemporalWorkflowService['nextWorkflowTask'];
  readonly workflowControlHistoryState: TemporalWorkflowService['workflowControlHistoryState'];
  readonly workflowQueryTaskPolicySummary: TemporalWorkflowService['workflowQueryTaskPolicySummary'];
  readonly workflowUpdateHistoryState: TemporalWorkflowService['workflowUpdateHistoryState'];
}

/** The service itself, viewed as the host of its components. */
export function workflowServiceHost(service: TemporalWorkflowService): WorkflowServiceHost {
  return service as unknown as WorkflowServiceHost;
}
