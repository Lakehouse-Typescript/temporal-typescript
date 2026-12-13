import type { MethodDefinition, ServiceDefinition } from '@grpc/grpc-js';
import { temporal, temporalProtoRoot } from '../temporal-proto.js';

interface ProtobufMessageType {
  encode(value: unknown): { finish(): Uint8Array };
  decode(value: Uint8Array): unknown;
}

interface ProtoMethodReflection {
  name: string;
  requestType: string;
  responseType: string;
  requestStream?: boolean;
  responseStream?: boolean;
}

interface ProtoNamespaceReflection {
  lookupType(name: string): ProtobufMessageType;
}

interface ProtoServiceReflection {
  fullName: string;
  methods: Record<string, ProtoMethodReflection>;
  parent: ProtoNamespaceReflection;
}

interface MutableProtoNamespace extends ProtoNamespaceReflection {
  addJSON(nestedJson: Record<string, unknown>): MutableProtoNamespace;
  lookupService(name: string): ProtoServiceReflection;
  resolveAll(): void;
}

const service = temporal.api.workflowservice.v1.WorkflowService as unknown as ProtoServiceReflection;
const operatorService = temporal.api.operatorservice.v1.OperatorService as unknown as ProtoServiceReflection;
const protoRoot = temporal as unknown as MutableProtoNamespace;

protoRoot.addJSON({
  server: {
    nested: {
      api: {
        nested: {
          taskqueue: {
            nested: {
              v1: {
                nested: {
                  FairLevel: {
                    fields: {
                      taskPass: { type: 'int64', id: 1, protoName: 'task_pass' },
                      taskId: { type: 'int64', id: 2, protoName: 'task_id' },
                    },
                  },
                  InternalTaskQueueStatus: {
                    fields: {
                      readLevel: { type: 'int64', id: 1, protoName: 'read_level' },
                      ackLevel: { type: 'int64', id: 2, protoName: 'ack_level' },
                      taskIdBlock: { type: 'temporal.api.taskqueue.v1.TaskIdBlock', id: 3, protoName: 'task_id_block' },
                      loadedTasks: { type: 'int64', id: 4, protoName: 'loaded_tasks' },
                      approximateBacklogCount: { type: 'int64', id: 5, protoName: 'approximate_backlog_count' },
                      maxReadLevel: { type: 'int64', id: 6, protoName: 'max_read_level' },
                      fairReadLevel: { type: 'temporal.server.api.taskqueue.v1.FairLevel', id: 7, protoName: 'fair_read_level' },
                      fairAckLevel: { type: 'temporal.server.api.taskqueue.v1.FairLevel', id: 8, protoName: 'fair_ack_level' },
                      fairMaxReadLevel: { type: 'temporal.server.api.taskqueue.v1.FairLevel', id: 9, protoName: 'fair_max_read_level' },
                      draining: { type: 'bool', id: 10 },
                      backlogDrained: { type: 'bool', id: 11, protoName: 'backlog_drained' },
                      fairnessKeyCountEstimate: { type: 'int64', id: 12, protoName: 'fairness_key_count_estimate' },
                    },
                  },
                  TaskQueueVersionInfoInternal: {
                    fields: {
                      physicalTaskQueueInfo: {
                        type: 'temporal.server.api.taskqueue.v1.PhysicalTaskQueueInfo',
                        id: 2,
                        protoName: 'physical_task_queue_info',
                      },
                    },
                  },
                  PhysicalTaskQueueInfo: {
                    fields: {
                      pollers: { rule: 'repeated', type: 'temporal.api.taskqueue.v1.PollerInfo', id: 1 },
                      taskQueueStats: { type: 'temporal.api.taskqueue.v1.TaskQueueStats', id: 2, protoName: 'task_queue_stats' },
                      internalTaskQueueStatus: {
                        rule: 'repeated',
                        type: 'temporal.server.api.taskqueue.v1.InternalTaskQueueStatus',
                        id: 3,
                        protoName: 'internal_task_queue_status',
                      },
                      taskQueueStatsByPriorityKey: {
                        keyType: 'int32',
                        type: 'temporal.api.taskqueue.v1.TaskQueueStats',
                        id: 4,
                        protoName: 'task_queue_stats_by_priority_key',
                      },
                    },
                  },
                  TaskQueuePartition: {
                    oneofs: { partitionId: { oneof: ['normalPartitionId', 'stickyName', 'workerCommands'] } },
                    fields: {
                      taskQueue: { type: 'string', id: 1, protoName: 'task_queue' },
                      taskQueueType: { type: 'temporal.api.enums.v1.TaskQueueType', id: 2, protoName: 'task_queue_type' },
                      normalPartitionId: { type: 'int32', id: 3, protoName: 'normal_partition_id' },
                      stickyName: { type: 'string', id: 4, protoName: 'sticky_name' },
                      workerCommands: { type: 'temporal.server.api.taskqueue.v1.WorkerCommandsPartitionId', id: 5, protoName: 'worker_commands' },
                    },
                  },
                  WorkerCommandsPartitionId: { fields: {} },
                  PartitionScaleInfo: {
                    fields: {
                      read: { type: 'int32', id: 1 },
                      write: { type: 'int32', id: 2 },
                      backlogCounts: { type: 'bytes', id: 3, protoName: 'backlog_counts' },
                      backlogCap: { type: 'int32', id: 4, protoName: 'backlog_cap' },
                      version: { type: 'sfixed64', id: 10 },
                    },
                  },
                },
              },
            },
          },
          matchingservice: {
            nested: {
              v1: {
                nested: {
                  PollConditions: {
                    fields: {
                      minPriority: { type: 'int32', id: 1, protoName: 'min_priority' },
                      noWait: { type: 'bool', id: 2, protoName: 'no_wait' },
                    },
                  },
                  PollWorkflowTaskQueueRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      pollerId: { type: 'string', id: 2, protoName: 'poller_id' },
                      pollRequest: {
                        type: 'temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest',
                        id: 3,
                        protoName: 'poll_request',
                      },
                      forwardedSource: { type: 'string', id: 4, protoName: 'forwarded_source' },
                      conditions: { type: 'temporal.server.api.matchingservice.v1.PollConditions', id: 5 },
                      partitionId: { type: 'int32', id: 6, protoName: 'partition_id' },
                      partitionIdSet: { type: 'bool', id: 7, protoName: 'partition_id_set' },
                    },
                  },
                  PollWorkflowTaskQueueResponse: {
                    fields: {
                      taskToken: { type: 'bytes', id: 1, protoName: 'task_token' },
                      workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2, protoName: 'workflow_execution' },
                      workflowType: { type: 'temporal.api.common.v1.WorkflowType', id: 3, protoName: 'workflow_type' },
                      previousStartedEventId: { type: 'int64', id: 4, protoName: 'previous_started_event_id' },
                      startedEventId: { type: 'int64', id: 5, protoName: 'started_event_id' },
                      attempt: { type: 'int32', id: 6 },
                      nextEventId: { type: 'int64', id: 7, protoName: 'next_event_id' },
                      backlogCountHint: { type: 'int64', id: 8, protoName: 'backlog_count_hint' },
                      stickyExecutionEnabled: { type: 'bool', id: 9, protoName: 'sticky_execution_enabled' },
                      query: { type: 'temporal.api.query.v1.WorkflowQuery', id: 10 },
                      workflowExecutionTaskQueue: { type: 'temporal.api.taskqueue.v1.TaskQueue', id: 12, protoName: 'workflow_execution_task_queue' },
                      branchToken: { type: 'bytes', id: 14, protoName: 'branch_token' },
                      scheduledTime: { type: 'google.protobuf.Timestamp', id: 15, protoName: 'scheduled_time' },
                      startedTime: { type: 'google.protobuf.Timestamp', id: 16, protoName: 'started_time' },
                      queries: { keyType: 'string', type: 'temporal.api.query.v1.WorkflowQuery', id: 17 },
                      messages: { rule: 'repeated', type: 'temporal.api.protocol.v1.Message', id: 18 },
                      history: { type: 'temporal.api.history.v1.History', id: 19 },
                      nextPageToken: { type: 'bytes', id: 20, protoName: 'next_page_token' },
                      pollerScalingDecision: { type: 'temporal.api.taskqueue.v1.PollerScalingDecision', id: 21, protoName: 'poller_scaling_decision' },
                      rawHistory: { type: 'temporal.api.history.v1.History', id: 22, protoName: 'raw_history' },
                    },
                  },
                  PollActivityTaskQueueRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      pollerId: { type: 'string', id: 2, protoName: 'poller_id' },
                      pollRequest: {
                        type: 'temporal.api.workflowservice.v1.PollActivityTaskQueueRequest',
                        id: 3,
                        protoName: 'poll_request',
                      },
                      forwardedSource: { type: 'string', id: 4, protoName: 'forwarded_source' },
                      conditions: { type: 'temporal.server.api.matchingservice.v1.PollConditions', id: 5 },
                      partitionId: { type: 'int32', id: 6, protoName: 'partition_id' },
                      partitionIdSet: { type: 'bool', id: 7, protoName: 'partition_id_set' },
                      resolvedPrincipal: { type: 'temporal.api.common.v1.ResolvedPrincipal', id: 8, protoName: 'resolved_principal' },
                    },
                  },
                  PollActivityTaskQueueResponse: {
                    fields: {
                      taskToken: { type: 'bytes', id: 1, protoName: 'task_token' },
                      workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2, protoName: 'workflow_execution' },
                      activityId: { type: 'string', id: 3, protoName: 'activity_id' },
                      activityType: { type: 'temporal.api.common.v1.ActivityType', id: 4, protoName: 'activity_type' },
                      input: { type: 'temporal.api.common.v1.Payloads', id: 5 },
                      scheduledTime: { type: 'google.protobuf.Timestamp', id: 6, protoName: 'scheduled_time' },
                      scheduleToCloseTimeout: { type: 'google.protobuf.Duration', id: 7, protoName: 'schedule_to_close_timeout' },
                      startedTime: { type: 'google.protobuf.Timestamp', id: 8, protoName: 'started_time' },
                      startToCloseTimeout: { type: 'google.protobuf.Duration', id: 9, protoName: 'start_to_close_timeout' },
                      heartbeatTimeout: { type: 'google.protobuf.Duration', id: 10, protoName: 'heartbeat_timeout' },
                      attempt: { type: 'int32', id: 11 },
                      currentAttemptScheduledTime: { type: 'google.protobuf.Timestamp', id: 12, protoName: 'current_attempt_scheduled_time' },
                      heartbeatDetails: { type: 'temporal.api.common.v1.Payloads', id: 13, protoName: 'heartbeat_details' },
                      workflowType: { type: 'temporal.api.common.v1.WorkflowType', id: 14, protoName: 'workflow_type' },
                      workflowNamespace: { type: 'string', id: 15, protoName: 'workflow_namespace' },
                      header: { type: 'temporal.api.common.v1.Header', id: 16 },
                      pollerScalingDecision: { type: 'temporal.api.taskqueue.v1.PollerScalingDecision', id: 17, protoName: 'poller_scaling_decision' },
                      priority: { type: 'temporal.api.common.v1.Priority', id: 18 },
                      retryPolicy: { type: 'temporal.api.common.v1.RetryPolicy', id: 19, protoName: 'retry_policy' },
                      activityRunId: { type: 'string', id: 20, protoName: 'activity_run_id' },
                      propagatedNexusSerializationContext: { type: 'temporal.api.nexus.v1.PropagatedSerializationContext', id: 21, protoName: 'propagated_nexus_serialization_context' },
                      scheduledEventId: { type: 'int64', id: 22, protoName: 'scheduled_event_id' },
                    },
                  },
                  PollNexusTaskQueueRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      pollerId: { type: 'string', id: 2, protoName: 'poller_id' },
                      request: { type: 'temporal.api.workflowservice.v1.PollNexusTaskQueueRequest', id: 3 },
                      forwardedSource: { type: 'string', id: 4, protoName: 'forwarded_source' },
                      conditions: { type: 'temporal.server.api.matchingservice.v1.PollConditions', id: 5 },
                      partitionId: { type: 'int32', id: 6, protoName: 'partition_id' },
                      partitionIdSet: { type: 'bool', id: 7, protoName: 'partition_id_set' },
                    },
                  },
                  PollNexusTaskQueueResponse: {
                    fields: {
                      response: { type: 'temporal.api.workflowservice.v1.PollNexusTaskQueueResponse', id: 1 },
                    },
                  },
                  DispatchWorkerCommandRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'temporal.api.taskqueue.v1.TaskQueue', id: 2, protoName: 'task_queue' },
                      dispatchId: { type: 'string', id: 3, protoName: 'dispatch_id' },
                      request: { type: 'temporal.api.nexus.v1.Request', id: 4 },
                      timeoutMs: { type: 'int32', id: 5, protoName: 'timeout_ms' },
                    },
                  },
                  DispatchWorkerCommandResponse: {
                    fields: {
                      responsePayload: { type: 'bytes', id: 1, protoName: 'response_payload' },
                      failureJson: { type: 'string', id: 2, protoName: 'failure_json' },
                      timedOut: { type: 'bool', id: 3, protoName: 'timed_out' },
                    },
                  },
                  RespondWorkerCommandRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      dispatchId: { type: 'string', id: 3, protoName: 'dispatch_id' },
                      responsePayload: { type: 'bytes', id: 4, protoName: 'response_payload' },
                      failureJson: { type: 'string', id: 5, protoName: 'failure_json' },
                    },
                  },
                  RespondWorkerCommandResponse: { fields: {} },
                  DispatchNexusTaskRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'temporal.api.taskqueue.v1.TaskQueue', id: 2, protoName: 'task_queue' },
                      dispatchId: { type: 'string', id: 3, protoName: 'dispatch_id' },
                      request: { type: 'temporal.api.nexus.v1.Request', id: 4 },
                      timeoutMs: { type: 'int32', id: 5, protoName: 'timeout_ms' },
                      operationTimeoutMs: { type: 'int32', id: 6, protoName: 'operation_timeout_ms' },
                    },
                  },
                  DispatchNexusTaskResponse: {
                    fields: {
                      response: { type: 'temporal.api.nexus.v1.Response', id: 1 },
                      failureJson: { type: 'string', id: 2, protoName: 'failure_json' },
                      timedOut: { type: 'bool', id: 3, protoName: 'timed_out' },
                    },
                  },
                  RespondNexusTaskDispatchRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      dispatchId: { type: 'string', id: 3, protoName: 'dispatch_id' },
                      response: { type: 'temporal.api.nexus.v1.Response', id: 4 },
                      failureJson: { type: 'string', id: 5, protoName: 'failure_json' },
                    },
                  },
                  RespondNexusTaskDispatchResponse: { fields: {} },
                  CancelOutstandingPollRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueueType: { type: 'temporal.api.enums.v1.TaskQueueType', id: 2, protoName: 'task_queue_type' },
                      taskQueue: { type: 'temporal.api.taskqueue.v1.TaskQueue', id: 3, protoName: 'task_queue' },
                      pollerId: { type: 'string', id: 4, protoName: 'poller_id' },
                      rememberForPendingPoll: { type: 'bool', id: 5, protoName: 'remember_for_pending_poll' },
                    },
                  },
                  CancelOutstandingPollResponse: { fields: {} },
                  CancelOutstandingWorkerPollsRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'temporal.api.taskqueue.v1.TaskQueue', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'temporal.api.enums.v1.TaskQueueType', id: 3, protoName: 'task_queue_type' },
                      workerInstanceKey: { type: 'string', id: 4, protoName: 'worker_instance_key' },
                      workerIdentity: { type: 'string', id: 5, protoName: 'worker_identity' },
                    },
                  },
                  CancelOutstandingWorkerPollsResponse: {
                    fields: { cancelledCount: { type: 'int32', id: 1, protoName: 'cancelled_count' } },
                  },
                  SyncTaskQueueTaskRequest: {
                    fields: { payload: { type: 'bytes', id: 1 } },
                  },
                  SyncTaskQueueTaskResponse: { fields: {} },
                  AddSpeculativeWorkflowTaskRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 3, protoName: 'workflow_execution' },
                      createdAt: { type: 'int64', id: 4, protoName: 'created_at' },
                      attempt: { type: 'int32', id: 5 },
                    },
                  },
                  AddSpeculativeWorkflowTaskResponse: { fields: {} },
                  GetTaskQueueTasksRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                      subqueue: { type: 'int32', id: 4 },
                      inclusiveMinPass: { type: 'int64', id: 5, protoName: 'inclusive_min_pass' },
                      inclusiveMinTaskId: { type: 'int64', id: 6, protoName: 'inclusive_min_task_id' },
                      exclusiveMaxTaskId: { type: 'int64', id: 7, protoName: 'exclusive_max_task_id' },
                      afterTaskPass: { type: 'int64', id: 8, protoName: 'after_task_pass' },
                      afterTaskId: { type: 'int64', id: 9, protoName: 'after_task_id' },
                      limit: { type: 'int32', id: 10 },
                    },
                  },
                  GetTaskQueueTasksResponse: {
                    fields: { tasksJson: { type: 'string', id: 1, protoName: 'tasks_json' } },
                  },
                  GetTaskQueuePartitionOwnersRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                    },
                  },
                  GetTaskQueuePartitionOwnersResponse: {
                    fields: {
                      ownersJson: { type: 'string', id: 1, protoName: 'owners_json' },
                      partitionCount: { type: 'int32', id: 2, protoName: 'partition_count' },
                    },
                  },
                  GetTaskQueuePartitionDiagnosticsRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                      partitionId: { type: 'int32', id: 4, protoName: 'partition_id' },
                      workerCommands: { type: 'bool', id: 5, protoName: 'worker_commands' },
                    },
                  },
                  GetTaskQueuePartitionDiagnosticsResponse: {
                    fields: {
                      approximateBacklogCount: { type: 'int64', id: 1, protoName: 'approximate_backlog_count' },
                      approximateBacklogAgeMs: { type: 'int64', id: 2, protoName: 'approximate_backlog_age_ms' },
                      pollersJson: { type: 'string', id: 3, protoName: 'pollers_json' },
                      tasksAddRate: { type: 'double', id: 4, protoName: 'tasks_add_rate' },
                      tasksDispatchRate: { type: 'double', id: 5, protoName: 'tasks_dispatch_rate' },
                    },
                  },
                  GetTaskQueueUserDataRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      lastKnownUserDataVersion: { type: 'int64', id: 3, protoName: 'last_known_user_data_version' },
                      waitNewData: { type: 'bool', id: 4, protoName: 'wait_new_data' },
                      taskQueueType: { type: 'int32', id: 5, protoName: 'task_queue_type' },
                      onlyIfLoaded: { type: 'bool', id: 6, protoName: 'only_if_loaded' },
                      lastKnownEphemeralDataVersion: { type: 'int64', id: 7, protoName: 'last_known_ephemeral_data_version' },
                    },
                  },
                  GetTaskQueueUserDataResponse: {
                    fields: {
                      userData: { type: 'bytes', id: 2, protoName: 'user_data' },
                      ephemeralData: { type: 'bytes', id: 3, protoName: 'ephemeral_data' },
                    },
                  },
                  ApplyTaskQueueUserDataReplicationEventRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      userData: { type: 'bytes', id: 3, protoName: 'user_data' },
                    },
                  },
                  ApplyTaskQueueUserDataReplicationEventResponse: { fields: {} },
                  DeleteNamespaceUserDataRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                    },
                  },
                  DeleteNamespaceUserDataResponse: { fields: {} },
                  SyncTaskQueueVersioningProjectionRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      sourceRevision: { type: 'int64', id: 3, protoName: 'source_revision' },
                      payloadJson: { type: 'string', id: 4, protoName: 'payload_json' },
                    },
                  },
                  SyncTaskQueueVersioningProjectionResponse: { fields: {} },
                  SyncWorkerDeploymentTaskQueueDataRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                      deploymentName: { type: 'string', id: 4, protoName: 'deployment_name' },
                      routingConfigBase64: { type: 'string', id: 5, protoName: 'routing_config_base64' },
                      upsertBuildIds: { type: 'string', id: 6, rule: 'repeated', protoName: 'upsert_build_ids' },
                      forgetBuildIds: { type: 'string', id: 7, rule: 'repeated', protoName: 'forget_build_ids' },
                      removeDeployment: { type: 'bool', id: 8, protoName: 'remove_deployment' },
                    },
                  },
                  SyncWorkerDeploymentTaskQueueDataResponse: { fields: {} },
                  MatchingService: {
                    methods: {
                      PollWorkflowTaskQueue: {
                        requestType: 'PollWorkflowTaskQueueRequest',
                        responseType: 'PollWorkflowTaskQueueResponse',
                      },
                      PollActivityTaskQueue: {
                        requestType: 'PollActivityTaskQueueRequest',
                        responseType: 'PollActivityTaskQueueResponse',
                      },
                      PollNexusTaskQueue: {
                        requestType: 'PollNexusTaskQueueRequest',
                        responseType: 'PollNexusTaskQueueResponse',
                      },
                      DispatchWorkerCommand: {
                        requestType: 'DispatchWorkerCommandRequest',
                        responseType: 'DispatchWorkerCommandResponse',
                      },
                      RespondWorkerCommand: {
                        requestType: 'RespondWorkerCommandRequest',
                        responseType: 'RespondWorkerCommandResponse',
                      },
                      DispatchNexusTask: {
                        requestType: 'DispatchNexusTaskRequest',
                        responseType: 'DispatchNexusTaskResponse',
                      },
                      RespondNexusTaskDispatch: {
                        requestType: 'RespondNexusTaskDispatchRequest',
                        responseType: 'RespondNexusTaskDispatchResponse',
                      },
                      CancelOutstandingPoll: {
                        requestType: 'CancelOutstandingPollRequest',
                        responseType: 'CancelOutstandingPollResponse',
                      },
                      CancelOutstandingWorkerPolls: {
                        requestType: 'CancelOutstandingWorkerPollsRequest',
                        responseType: 'CancelOutstandingWorkerPollsResponse',
                      },
                      SyncTaskQueueTask: {
                        requestType: 'SyncTaskQueueTaskRequest',
                        responseType: 'SyncTaskQueueTaskResponse',
                      },
                      AddSpeculativeWorkflowTask: {
                        requestType: 'AddSpeculativeWorkflowTaskRequest',
                        responseType: 'AddSpeculativeWorkflowTaskResponse',
                      },
                      GetTaskQueueTasks: {
                        requestType: 'GetTaskQueueTasksRequest',
                        responseType: 'GetTaskQueueTasksResponse',
                      },
                      GetTaskQueuePartitionOwners: {
                        requestType: 'GetTaskQueuePartitionOwnersRequest',
                        responseType: 'GetTaskQueuePartitionOwnersResponse',
                      },
                      GetTaskQueuePartitionDiagnostics: {
                        requestType: 'GetTaskQueuePartitionDiagnosticsRequest',
                        responseType: 'GetTaskQueuePartitionDiagnosticsResponse',
                      },
                      GetTaskQueueUserData: {
                        requestType: 'GetTaskQueueUserDataRequest',
                        responseType: 'GetTaskQueueUserDataResponse',
                      },
                      ApplyTaskQueueUserDataReplicationEvent: {
                        requestType: 'ApplyTaskQueueUserDataReplicationEventRequest',
                        responseType: 'ApplyTaskQueueUserDataReplicationEventResponse',
                      },
                      DeleteNamespaceUserData: {
                        requestType: 'DeleteNamespaceUserDataRequest',
                        responseType: 'DeleteNamespaceUserDataResponse',
                      },
                      SyncTaskQueueVersioningProjection: {
                        requestType: 'SyncTaskQueueVersioningProjectionRequest',
                        responseType: 'SyncTaskQueueVersioningProjectionResponse',
                      },
                      SyncWorkerDeploymentTaskQueueData: {
                        requestType: 'SyncWorkerDeploymentTaskQueueDataRequest',
                        responseType: 'SyncWorkerDeploymentTaskQueueDataResponse',
                      },
                    },
                  },
                },
              },
            },
          },
          adminservice: {
            nested: {
              v1: {
                nested: {
                  GetWorkflowExecutionRawHistoryV2Request: {
                    fields: {
                      execution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2 },
                      startEventId: { type: 'int64', id: 3, protoName: 'start_event_id' },
                      startEventVersion: { type: 'int64', id: 4, protoName: 'start_event_version' },
                      endEventId: { type: 'int64', id: 5, protoName: 'end_event_id' },
                      endEventVersion: { type: 'int64', id: 6, protoName: 'end_event_version' },
                      maximumPageSize: { type: 'int32', id: 7, protoName: 'maximum_page_size' },
                      nextPageToken: { type: 'bytes', id: 8, protoName: 'next_page_token' },
                      namespaceId: { type: 'string', id: 9, protoName: 'namespace_id' },
                    },
                  },
                  GetWorkflowExecutionRawHistoryV2Response: {
                    fields: {
                      nextPageToken: { type: 'bytes', id: 1, protoName: 'next_page_token' },
                      historyBatches: {
                        rule: 'repeated',
                        type: 'temporal.api.common.v1.DataBlob',
                        id: 2,
                        protoName: 'history_batches',
                      },
                      versionHistory: {
                        type: 'temporal.server.api.history.v1.VersionHistory',
                        id: 3,
                        protoName: 'version_history',
                      },
                      historyNodeIds: { rule: 'repeated', type: 'int64', id: 4, protoName: 'history_node_ids' },
                    },
                  },
                  GetWorkflowExecutionRawHistoryRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      execution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2 },
                      startEventId: { type: 'int64', id: 3, protoName: 'start_event_id' },
                      startEventVersion: { type: 'int64', id: 4, protoName: 'start_event_version' },
                      endEventId: { type: 'int64', id: 5, protoName: 'end_event_id' },
                      endEventVersion: { type: 'int64', id: 6, protoName: 'end_event_version' },
                      maximumPageSize: { type: 'int32', id: 7, protoName: 'maximum_page_size' },
                      nextPageToken: { type: 'bytes', id: 8, protoName: 'next_page_token' },
                    },
                  },
                  RefreshWorkflowTasksRequest: {
                    fields: {
                      execution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2 },
                      namespaceId: { type: 'string', id: 3, protoName: 'namespace_id' },
                      archetype: { type: 'string', id: 4 },
                      archetypeId: { type: 'uint32', id: 5, protoName: 'archetype_id' },
                      minNamespaceConfigVersion: { type: 'int64', id: 6, protoName: 'min_namespace_config_version' },
                    },
                  },
                  RefreshWorkflowTasksResponse: { fields: {} },
                  GetWorkflowExecutionRawHistoryResponse: {
                    fields: {
                      nextPageToken: { type: 'bytes', id: 1, protoName: 'next_page_token' },
                      historyBatches: {
                        rule: 'repeated',
                        type: 'temporal.api.common.v1.DataBlob',
                        id: 2,
                        protoName: 'history_batches',
                      },
                      versionHistory: {
                        type: 'temporal.server.api.history.v1.VersionHistory',
                        id: 3,
                        protoName: 'version_history',
                      },
                      historyNodeIds: { rule: 'repeated', type: 'int64', id: 4, protoName: 'history_node_ids' },
                    },
                  },
                  DescribeHistoryHostRequest: {
                    fields: {
                      hostAddress: { type: 'string', id: 1, protoName: 'host_address' },
                      shardId: { type: 'int32', id: 2, protoName: 'shard_id' },
                      namespace: { type: 'string', id: 3 },
                      workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 4, protoName: 'workflow_execution' },
                    },
                  },
                  DescribeHistoryHostResponse: {
                    fields: {
                      shardsNumber: { type: 'int32', id: 1, protoName: 'shards_number' },
                      shardIds: { rule: 'repeated', type: 'int32', id: 2, protoName: 'shard_ids' },
                      namespaceCache: { type: 'temporal.server.api.namespace.v1.NamespaceCacheInfo', id: 3, protoName: 'namespace_cache' },
                      address: { type: 'string', id: 5 },
                    },
                  },
                  DeepHealthCheckRequest: { fields: {} },
                  DeepHealthCheckResponse: {
                    fields: {
                      state: { type: 'temporal.server.api.enums.v1.HealthState', id: 1 },
                      services: { rule: 'repeated', type: 'temporal.server.api.health.v1.ServiceHealthDetail', id: 2 },
                      unenforcedState: { type: 'temporal.server.api.enums.v1.HealthState', id: 3, protoName: 'unenforced_state' },
                    },
                  },
                  GetTaskQueueTasksRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'temporal.api.enums.v1.TaskQueueType', id: 3, protoName: 'task_queue_type' },
                      minTaskId: { type: 'int64', id: 4, protoName: 'min_task_id' },
                      maxTaskId: { type: 'int64', id: 5, protoName: 'max_task_id' },
                      batchSize: { type: 'int32', id: 6, protoName: 'batch_size' },
                      nextPageToken: { type: 'bytes', id: 7, protoName: 'next_page_token' },
                      subqueue: { type: 'int32', id: 8 },
                      minPass: { type: 'int64', id: 9, protoName: 'min_pass' },
                    },
                  },
                  GetTaskQueueTasksResponse: {
                    fields: {
                      tasks: { rule: 'repeated', type: 'temporal.server.api.persistence.v1.AllocatedTaskInfo', id: 1 },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  DescribeTaskQueuePartitionRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      taskQueuePartition: {
                        type: 'temporal.server.api.taskqueue.v1.TaskQueuePartition',
                        id: 2,
                        protoName: 'task_queue_partition',
                      },
                      buildIds: { type: 'temporal.api.taskqueue.v1.TaskQueueVersionSelection', id: 3, protoName: 'build_ids' },
                    },
                  },
                  DescribeTaskQueuePartitionResponse: {
                    fields: {
                      versionsInfoInternal: {
                        keyType: 'string',
                        type: 'temporal.server.api.taskqueue.v1.TaskQueueVersionInfoInternal',
                        id: 1,
                        protoName: 'versions_info_internal',
                      },
                      scaleInfo: { type: 'temporal.server.api.taskqueue.v1.PartitionScaleInfo', id: 2, protoName: 'scale_info' },
                    },
                  },
                  GetTaskQueueUserDataRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                      taskQueueType: { type: 'temporal.api.enums.v1.TaskQueueType', id: 3, protoName: 'task_queue_type' },
                      partitionId: { type: 'int32', id: 4, protoName: 'partition_id' },
                    },
                  },
                  GetTaskQueueUserDataResponse: {
                    fields: {
                      // TaskQueueTypeUserData is carried as its raw protobuf bytes so unknown fields survive.
                      userData: { type: 'bytes', id: 1, protoName: 'user_data' },
                      version: { type: 'int64', id: 2 },
                    },
                  },
                  ListHistoryTasksRequest: {
                    fields: {
                      shardId: { type: 'int32', id: 1, protoName: 'shard_id' },
                      category: { type: 'int32', id: 2 },
                      taskRange: { type: 'temporal.server.api.history.v1.TaskRange', id: 3, protoName: 'task_range' },
                      batchSize: { type: 'int32', id: 4, protoName: 'batch_size' },
                      nextPageToken: { type: 'bytes', id: 5, protoName: 'next_page_token' },
                    },
                  },
                  ListHistoryTasksResponse: {
                    fields: {
                      tasks: { rule: 'repeated', type: 'temporal.server.api.adminservice.v1.Task', id: 1 },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  RemoveTaskRequest: {
                    fields: {
                      shardId: { type: 'int32', id: 1, protoName: 'shard_id' },
                      category: { type: 'int32', id: 2 },
                      taskId: { type: 'int64', id: 3, protoName: 'task_id' },
                      visibilityTime: { type: 'google.protobuf.Timestamp', id: 4, protoName: 'visibility_time' },
                    },
                  },
                  RemoveTaskResponse: { fields: {} },
                  Task: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      taskId: { type: 'int64', id: 4, protoName: 'task_id' },
                      taskType: { type: 'temporal.server.api.enums.v1.TaskType', id: 5, protoName: 'task_type' },
                      fireTime: { type: 'google.protobuf.Timestamp', id: 6, protoName: 'fire_time' },
                      version: { type: 'int64', id: 7 },
                    },
                  },
                  GetShardRequest: {
                    fields: { shardId: { type: 'int32', id: 1, protoName: 'shard_id' } },
                  },
                  GetShardResponse: {
                    fields: {
                      shardInfo: {
                        type: 'temporal.server.api.persistence.v1.ShardInfo',
                        id: 1,
                        protoName: 'shard_info',
                      },
                    },
                  },
                  ListClustersRequest: {
                    fields: {
                      pageSize: { type: 'int32', id: 1, protoName: 'page_size' },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  ListClustersResponse: {
                    fields: {
                      clusters: {
                        rule: 'repeated',
                        type: 'temporal.server.api.persistence.v1.ClusterMetadata',
                        id: 1,
                      },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  AddOrUpdateRemoteClusterRequest: {
                    fields: {
                      frontendAddress: { type: 'string', id: 1, protoName: 'frontend_address' },
                      enableRemoteClusterConnection: { type: 'bool', id: 2, protoName: 'enable_remote_cluster_connection' },
                      frontendHttpAddress: { type: 'string', id: 3, protoName: 'frontend_http_address' },
                      enableReplication: { type: 'bool', id: 4, protoName: 'enable_replication' },
                      adminAddress: { type: 'string', id: 5, protoName: 'admin_address' },
                    },
                  },
                  AddOrUpdateRemoteClusterResponse: { fields: {} },
                  DeleteWorkflowExecutionRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      execution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2 },
                      archetype: { type: 'string', id: 3 },
                      archetypeId: { type: 'uint32', id: 4, protoName: 'archetype_id' },
                    },
                  },
                  DeleteWorkflowExecutionResponse: {
                    fields: { warnings: { rule: 'repeated', type: 'string', id: 1 } },
                  },
                  VisibilityExecutionInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      namespace: { type: 'string', id: 2 },
                      archetypeId: { type: 'uint32', id: 3, protoName: 'archetype_id' },
                      businessId: { type: 'string', id: 4, protoName: 'business_id' },
                      runId: { type: 'string', id: 5, protoName: 'run_id' },
                      state: { type: 'temporal.server.api.enums.v1.WorkflowExecutionState', id: 6 },
                      startTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'start_time' },
                      closeTime: { type: 'google.protobuf.Timestamp', id: 8, protoName: 'close_time' },
                      executionDuration: { type: 'google.protobuf.Duration', id: 9, protoName: 'execution_duration' },
                      historyLength: { type: 'int64', id: 10, protoName: 'history_length' },
                      historySizeBytes: { type: 'int64', id: 11, protoName: 'history_size_bytes' },
                      stateTransitionCount: { type: 'int64', id: 12, protoName: 'state_transition_count' },
                    },
                  },
                  ListExecutionsRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      query: { type: 'string', id: 2 },
                      pageSize: { type: 'int32', id: 3, protoName: 'page_size' },
                      nextPageToken: { type: 'bytes', id: 4, protoName: 'next_page_token' },
                    },
                  },
                  ListExecutionsResponse: {
                    fields: {
                      executions: {
                        rule: 'repeated',
                        type: 'temporal.server.api.adminservice.v1.VisibilityExecutionInfo',
                        id: 1,
                      },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  CountExecutionsRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      query: { type: 'string', id: 2 },
                    },
                  },
                  CountExecutionsResponse: {
                    nested: {
                      AggregationGroup: {
                        fields: {
                          groupValues: {
                            rule: 'repeated',
                            type: 'temporal.api.common.v1.Payload',
                            id: 1,
                            protoName: 'group_values',
                          },
                          count: { type: 'int64', id: 2 },
                        },
                      },
                    },
                    fields: {
                      count: { type: 'int64', id: 1 },
                      groups: {
                        rule: 'repeated',
                        type: 'temporal.server.api.adminservice.v1.CountExecutionsResponse.AggregationGroup',
                        id: 2,
                      },
                    },
                  },
                  BatchOperationRefreshTasks: { fields: {} },
                  StartAdminBatchOperationRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      visibilityQuery: { type: 'string', id: 2, protoName: 'visibility_query' },
                      jobId: { type: 'string', id: 3, protoName: 'job_id' },
                      reason: { type: 'string', id: 4 },
                      executions: {
                        rule: 'repeated',
                        type: 'temporal.api.common.v1.WorkflowExecution',
                        id: 5,
                      },
                      identity: { type: 'string', id: 6 },
                      allNamespaces: { type: 'bool', id: 7, protoName: 'all_namespaces' },
                      refreshTasksOperation: {
                        type: 'temporal.server.api.adminservice.v1.BatchOperationRefreshTasks',
                        id: 10,
                        protoName: 'refresh_tasks_operation',
                      },
                      delegationOperation: {
                        type: 'temporal.api.enums.v1.BatchOperationType',
                        id: 11,
                        protoName: 'delegation_operation',
                      },
                    },
                  },
                  StartAdminBatchOperationResponse: {
                    fields: { workflowId: { type: 'string', id: 1, protoName: 'workflow_id' } },
                  },
                  CloseNamespaceRestoreRequest: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      restoreId: { type: 'string', id: 2, protoName: 'restore_id' },
                      state: { type: 'temporal.api.enums.v1.NamespaceRestoreState', id: 3 },
                    },
                  },
                  CloseNamespaceRestoreResponse: { fields: {} },
                  NamespaceRestoreInfo: {
                    fields: {
                      restoreId: { type: 'string', id: 1, protoName: 'restore_id' },
                      hostCluster: { type: 'string', id: 2, protoName: 'host_cluster' },
                      state: { type: 'temporal.api.enums.v1.NamespaceRestoreState', id: 3 },
                      startTime: { type: 'google.protobuf.Timestamp', id: 4, protoName: 'start_time' },
                      closeTime: { type: 'google.protobuf.Timestamp', id: 5, protoName: 'close_time' },
                    },
                  },
                  NamespaceRepairScope: {
                    fields: { refusalReason: { type: 'string', id: 1, protoName: 'refusal_reason' } },
                  },
                  RemoveRemoteClusterRequest: {
                    fields: { clusterName: { type: 'string', id: 1, protoName: 'cluster_name' } },
                  },
                  RemoveRemoteClusterResponse: { fields: {} },
                  GetNamespaceRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      id: { type: 'string', id: 2 },
                    },
                  },
                  GetNamespaceResponse: {
                    fields: {
                      info: { type: 'temporal.api.namespace.v1.NamespaceInfo', id: 3 },
                      config: { type: 'temporal.api.namespace.v1.NamespaceConfig', id: 4 },
                      replicationConfig: {
                        type: 'temporal.api.replication.v1.NamespaceReplicationConfig',
                        id: 5,
                        protoName: 'replication_config',
                      },
                      configVersion: { type: 'int64', id: 6, protoName: 'config_version' },
                      failoverVersion: { type: 'int64', id: 7, protoName: 'failover_version' },
                      failoverHistory: {
                        rule: 'repeated',
                        type: 'temporal.api.replication.v1.FailoverStatus',
                        id: 8,
                        protoName: 'failover_history',
                      },
                      isGlobalNamespace: { type: 'bool', id: 9, protoName: 'is_global_namespace' },
                      restoreInfo: { type: 'temporal.server.api.adminservice.v1.NamespaceRestoreInfo', id: 10, protoName: 'restore_info' },
                      repairScope: { type: 'temporal.server.api.adminservice.v1.NamespaceRepairScope', id: 11, protoName: 'repair_scope' },
                    },
                  },
                  GetRemoteClusterNamespaceRequest: {
                    oneofs: { selector: { oneof: ['remoteNamespaceName', 'remoteNamespaceId'] } },
                    fields: {
                      clusterName: { type: 'string', id: 1, protoName: 'cluster_name' },
                      remoteNamespaceName: { type: 'string', id: 2, protoName: 'remote_namespace_name' },
                      remoteNamespaceId: { type: 'string', id: 3, protoName: 'remote_namespace_id' },
                    },
                  },
                  GetRemoteClusterNamespaceResponse: {
                    fields: {
                      clusterName: { type: 'string', id: 1, protoName: 'cluster_name' },
                      namespace: { type: 'temporal.server.api.adminservice.v1.GetNamespaceResponse', id: 2 },
                    },
                  },
                  GetSearchAttributesRequest: {
                    fields: {
                      indexName: { type: 'string', id: 1, protoName: 'index_name' },
                      namespace: { type: 'string', id: 2 },
                    },
                  },
                  GetSearchAttributesResponse: {
                    fields: {
                      customAttributes: {
                        keyType: 'string',
                        type: 'temporal.api.enums.v1.IndexedValueType',
                        id: 1,
                        protoName: 'custom_attributes',
                      },
                      systemAttributes: {
                        keyType: 'string',
                        type: 'temporal.api.enums.v1.IndexedValueType',
                        id: 2,
                        protoName: 'system_attributes',
                      },
                      mapping: { keyType: 'string', type: 'string', id: 3 },
                      addWorkflowExecutionInfo: {
                        type: 'temporal.api.workflow.v1.WorkflowExecutionInfo',
                        id: 4,
                        protoName: 'add_workflow_execution_info',
                      },
                    },
                  },
                  AddSearchAttributesRequest: {
                    fields: {
                      searchAttributes: {
                        keyType: 'string',
                        type: 'temporal.api.enums.v1.IndexedValueType',
                        id: 1,
                        protoName: 'search_attributes',
                      },
                      indexName: { type: 'string', id: 2, protoName: 'index_name' },
                      skipSchemaUpdate: { type: 'bool', id: 3, protoName: 'skip_schema_update' },
                      namespace: { type: 'string', id: 4 },
                    },
                  },
                  AddSearchAttributesResponse: { fields: {} },
                  RemoveSearchAttributesRequest: {
                    fields: {
                      searchAttributes: {
                        rule: 'repeated',
                        type: 'string',
                        id: 1,
                        protoName: 'search_attributes',
                      },
                      indexName: { type: 'string', id: 2, protoName: 'index_name' },
                      namespace: { type: 'string', id: 3 },
                    },
                  },
                  RemoveSearchAttributesResponse: { fields: {} },
                  DescribeMutableStateRequest: {
                    fields: {
                      namespace: { type: 'string', id: 1 },
                      execution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2 },
                      skipForceReload: { type: 'bool', id: 3, protoName: 'skip_force_reload' },
                      archetype: { type: 'string', id: 4 },
                      archetypeId: { type: 'uint32', id: 5, protoName: 'archetype_id' },
                    },
                  },
                  DescribeMutableStateResponse: {
                    fields: {
                      shardId: { type: 'string', id: 1, protoName: 'shard_id' },
                      historyAddr: { type: 'string', id: 2, protoName: 'history_addr' },
                      cacheMutableState: {
                        type: 'temporal.server.api.persistence.v1.WorkflowMutableState',
                        id: 3,
                        protoName: 'cache_mutable_state',
                      },
                      databaseMutableState: {
                        type: 'temporal.server.api.persistence.v1.WorkflowMutableState',
                        id: 4,
                        protoName: 'database_mutable_state',
                      },
                      currentStorageUsage: {
                        type: 'temporal.server.api.persistence.v1.StorageUsage',
                        id: 5,
                        protoName: 'current_storage_usage',
                      },
                    },
                  },
                  DescribeClusterRequest: {
                    fields: { clusterName: { type: 'string', id: 1, protoName: 'cluster_name' } },
                  },
                  DescribeClusterResponse: {
                    fields: {
                      supportedClients: { keyType: 'string', type: 'string', id: 1, protoName: 'supported_clients' },
                      serverVersion: { type: 'string', id: 2, protoName: 'server_version' },
                      membershipInfo: {
                        type: 'temporal.server.api.cluster.v1.MembershipInfo',
                        id: 3,
                        protoName: 'membership_info',
                      },
                      clusterId: { type: 'string', id: 4, protoName: 'cluster_id' },
                      clusterName: { type: 'string', id: 5, protoName: 'cluster_name' },
                      historyShardCount: { type: 'int32', id: 6, protoName: 'history_shard_count' },
                      persistenceStore: { type: 'string', id: 7, protoName: 'persistence_store' },
                      visibilityStore: { type: 'string', id: 8, protoName: 'visibility_store' },
                      versionInfo: { type: 'temporal.api.version.v1.VersionInfo', id: 9, protoName: 'version_info' },
                      failoverVersionIncrement: { type: 'int64', id: 10, protoName: 'failover_version_increment' },
                      initialFailoverVersion: { type: 'int64', id: 11, protoName: 'initial_failover_version' },
                      isGlobalNamespaceEnabled: { type: 'bool', id: 12, protoName: 'is_global_namespace_enabled' },
                      tags: { keyType: 'string', type: 'string', id: 13 },
                      httpAddress: { type: 'string', id: 14, protoName: 'http_address' },
                    },
                  },
                  ListClusterMembersRequest: {
                    fields: {
                      lastHeartbeatWithin: { type: 'google.protobuf.Duration', id: 1, protoName: 'last_heartbeat_within' },
                      rpcAddress: { type: 'string', id: 2, protoName: 'rpc_address' },
                      hostId: { type: 'string', id: 3, protoName: 'host_id' },
                      role: { type: 'temporal.server.api.enums.v1.ClusterMemberRole', id: 4 },
                      sessionStartedAfterTime: {
                        type: 'google.protobuf.Timestamp', id: 5, protoName: 'session_started_after_time',
                      },
                      pageSize: { type: 'int32', id: 6, protoName: 'page_size' },
                      nextPageToken: { type: 'bytes', id: 7, protoName: 'next_page_token' },
                    },
                  },
                  ListClusterMembersResponse: {
                    fields: {
                      activeMembers: {
                        rule: 'repeated',
                        type: 'temporal.server.api.cluster.v1.ClusterMember',
                        id: 1,
                        protoName: 'active_members',
                      },
                      nextPageToken: { type: 'bytes', id: 2, protoName: 'next_page_token' },
                    },
                  },
                  AdminService: {
                    methods: {
                      DescribeHistoryHost: {
                        requestType: 'DescribeHistoryHostRequest',
                        responseType: 'DescribeHistoryHostResponse',
                      },
                      DeepHealthCheck: {
                        requestType: 'DeepHealthCheckRequest',
                        responseType: 'DeepHealthCheckResponse',
                      },
                      GetTaskQueueTasks: {
                        requestType: 'GetTaskQueueTasksRequest',
                        responseType: 'GetTaskQueueTasksResponse',
                      },
                      DescribeTaskQueuePartition: {
                        requestType: 'DescribeTaskQueuePartitionRequest',
                        responseType: 'DescribeTaskQueuePartitionResponse',
                      },
                      GetTaskQueueUserData: {
                        requestType: 'GetTaskQueueUserDataRequest',
                        responseType: 'GetTaskQueueUserDataResponse',
                      },
                      ListHistoryTasks: {
                        requestType: 'ListHistoryTasksRequest',
                        responseType: 'ListHistoryTasksResponse',
                      },
                      RemoveTask: {
                        requestType: 'RemoveTaskRequest',
                        responseType: 'RemoveTaskResponse',
                      },
                      DescribeCluster: {
                        requestType: 'DescribeClusterRequest',
                        responseType: 'DescribeClusterResponse',
                      },
                      GetWorkflowExecutionRawHistory: {
                        requestType: 'GetWorkflowExecutionRawHistoryRequest',
                        responseType: 'GetWorkflowExecutionRawHistoryResponse',
                      },
                      GetWorkflowExecutionRawHistoryV2: {
                        requestType: 'GetWorkflowExecutionRawHistoryV2Request',
                        responseType: 'GetWorkflowExecutionRawHistoryV2Response',
                      },
                      RefreshWorkflowTasks: {
                        requestType: 'RefreshWorkflowTasksRequest',
                        responseType: 'RefreshWorkflowTasksResponse',
                      },
                      GetShard: {
                        requestType: 'GetShardRequest',
                        responseType: 'GetShardResponse',
                      },
                      ListClusters: {
                        requestType: 'ListClustersRequest',
                        responseType: 'ListClustersResponse',
                      },
                      ListClusterMembers: {
                        requestType: 'ListClusterMembersRequest',
                        responseType: 'ListClusterMembersResponse',
                      },
                      AddOrUpdateRemoteCluster: {
                        requestType: 'AddOrUpdateRemoteClusterRequest',
                        responseType: 'AddOrUpdateRemoteClusterResponse',
                      },
                      DeleteWorkflowExecution: {
                        requestType: 'DeleteWorkflowExecutionRequest',
                        responseType: 'DeleteWorkflowExecutionResponse',
                      },
                      RemoveRemoteCluster: {
                        requestType: 'RemoveRemoteClusterRequest',
                        responseType: 'RemoveRemoteClusterResponse',
                      },
                      GetNamespace: {
                        requestType: 'GetNamespaceRequest',
                        responseType: 'GetNamespaceResponse',
                      },
                      GetRemoteClusterNamespace: {
                        requestType: 'GetRemoteClusterNamespaceRequest',
                        responseType: 'GetRemoteClusterNamespaceResponse',
                      },
                      GetSearchAttributes: {
                        requestType: 'GetSearchAttributesRequest',
                        responseType: 'GetSearchAttributesResponse',
                      },
                      AddSearchAttributes: {
                        requestType: 'AddSearchAttributesRequest',
                        responseType: 'AddSearchAttributesResponse',
                      },
                      RemoveSearchAttributes: {
                        requestType: 'RemoveSearchAttributesRequest',
                        responseType: 'RemoveSearchAttributesResponse',
                      },
                      DescribeMutableState: {
                        requestType: 'DescribeMutableStateRequest',
                        responseType: 'DescribeMutableStateResponse',
                      },
                      ListExecutions: {
                        requestType: 'ListExecutionsRequest',
                        responseType: 'ListExecutionsResponse',
                      },
                      CountExecutions: {
                        requestType: 'CountExecutionsRequest',
                        responseType: 'CountExecutionsResponse',
                      },
                      StartAdminBatchOperation: {
                        requestType: 'StartAdminBatchOperationRequest',
                        responseType: 'StartAdminBatchOperationResponse',
                      },
                      CloseNamespaceRestore: {
                        requestType: 'CloseNamespaceRestoreRequest',
                        responseType: 'CloseNamespaceRestoreResponse',
                      },
                    },
                  },
                },
              },
            },
          },
              historyservice: {
                nested: {
                  v1: {
                    nested: {
                      RecordWorkflowTaskStartedRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2, protoName: 'workflow_execution' },
                          scheduledEventId: { type: 'int64', id: 3, protoName: 'scheduled_event_id' },
                          requestId: { type: 'string', id: 5, protoName: 'request_id' },
                          pollRequest: { type: 'temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest', id: 6, protoName: 'poll_request' },
                          taskToken: { type: 'bytes', id: 1000, protoName: 'task_token' },
                          taskId: { type: 'string', id: 1001, protoName: 'task_id' },
                          attempt: { type: 'int32', id: 1002 },
                          leaseUntil: { type: 'int64', id: 1003, protoName: 'lease_until' },
                          taskRevision: { type: 'int64', id: 1004, protoName: 'task_revision' },
                        },
                      },
                      RecordWorkflowTaskStartedResponse: {
                        fields: {
                          pollResponse: { type: 'temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse', id: 1, protoName: 'poll_response' },
                        },
                      },
                      PollSpeculativeWorkflowTaskRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                          pollRequestJson: { type: 'string', id: 3, protoName: 'poll_request_json' },
                          workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 4, protoName: 'workflow_execution' },
                        },
                      },
                      PollSpeculativeWorkflowTaskResponse: {
                        fields: {
                          pollResponse: { type: 'temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse', id: 1, protoName: 'poll_response' },
                        },
                      },
                      RecordActivityTaskStartedRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2, protoName: 'workflow_execution' },
                          scheduledEventId: { type: 'int64', id: 3, protoName: 'scheduled_event_id' },
                          requestId: { type: 'string', id: 5, protoName: 'request_id' },
                          pollRequest: { type: 'temporal.api.workflowservice.v1.PollActivityTaskQueueRequest', id: 6, protoName: 'poll_request' },
                          taskToken: { type: 'bytes', id: 1000, protoName: 'task_token' },
                          taskId: { type: 'string', id: 1001, protoName: 'task_id' },
                          attempt: { type: 'int32', id: 1002 },
                          leaseUntil: { type: 'int64', id: 1003, protoName: 'lease_until' },
                          taskRevision: { type: 'int64', id: 1004, protoName: 'task_revision' },
                          resolvedPrincipal: { type: 'temporal.api.common.v1.ResolvedPrincipal', id: 1005, protoName: 'resolved_principal' },
                        },
                      },
                      RecordActivityTaskStartedResponse: {
                        fields: {
                          pollResponse: { type: 'temporal.api.workflowservice.v1.PollActivityTaskQueueResponse', id: 1, protoName: 'poll_response' },
                        },
                      },
                      RecordNexusTaskStartedRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          workflowExecution: { type: 'temporal.api.common.v1.WorkflowExecution', id: 2, protoName: 'workflow_execution' },
                          scheduledEventId: { type: 'int64', id: 3, protoName: 'scheduled_event_id' },
                          requestId: { type: 'string', id: 5, protoName: 'request_id' },
                          taskToken: { type: 'bytes', id: 1000, protoName: 'task_token' },
                          taskId: { type: 'string', id: 1001, protoName: 'task_id' },
                          taskKind: { type: 'string', id: 1002, protoName: 'task_kind' },
                          attempt: { type: 'int32', id: 1003 },
                          leaseUntil: { type: 'int64', id: 1004, protoName: 'lease_until' },
                          taskRevision: { type: 'int64', id: 1005, protoName: 'task_revision' },
                          pollRequest: { type: 'temporal.api.workflowservice.v1.PollNexusTaskQueueRequest', id: 6, protoName: 'poll_request' },
                        },
                      },
                      RecordNexusTaskStartedResponse: {
                        fields: {
                          pollResponse: { type: 'temporal.api.workflowservice.v1.PollNexusTaskQueueResponse', id: 1, protoName: 'poll_response' },
                        },
                      },
                      PrepareMatchingPollRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                          taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                          pollerId: { type: 'string', id: 4, protoName: 'poller_id' },
                          pollRequestJson: { type: 'string', id: 5, protoName: 'poll_request_json' },
                        },
                      },
                      PrepareMatchingPollResponse: {
                        fields: {
                          namespaceName: { type: 'string', id: 1, protoName: 'namespace_name' },
                          namespaceState: { type: 'int32', id: 2, protoName: 'namespace_state' },
                          activeClusterName: { type: 'string', id: 3, protoName: 'active_cluster_name' },
                          queueConfigJson: { type: 'string', id: 4, protoName: 'queue_config_json' },
                        },
                      },
                      GetPollerScalingStatsRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                          taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                          workerInstanceKey: { type: 'string', id: 4, protoName: 'worker_instance_key' },
                          identity: { type: 'string', id: 5 },
                          targetPollers: { type: 'int32', id: 6, protoName: 'target_pollers' },
                          recordTargetPoller: { type: 'bool', id: 7, protoName: 'record_target_poller' },
                        },
                      },
                      GetPollerScalingStatsResponse: {
                        fields: {
                          approximateBacklogCount: { type: 'int64', id: 1, protoName: 'approximate_backlog_count' },
                          approximateBacklogAgeMs: { type: 'int64', id: 2, protoName: 'approximate_backlog_age_ms' },
                          tasksAddRate: { type: 'double', id: 3, protoName: 'tasks_add_rate' },
                          tasksDispatchRate: { type: 'double', id: 4, protoName: 'tasks_dispatch_rate' },
                          taskAddToDispatchRatio: { type: 'double', id: 5, protoName: 'task_add_to_dispatch_ratio' },
                          enablePollerScalingDecisionMetrics: { type: 'bool', id: 6, protoName: 'enable_poller_scaling_decision_metrics' },
                          totalTargetPollers: { type: 'int64', id: 7, protoName: 'total_target_pollers' },
                          activePollerCount: { type: 'int32', id: 8, protoName: 'active_poller_count' },
                        },
                      },
                      EvaluateMatchingTaskCandidatesRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                          taskQueueType: { type: 'int32', id: 3, protoName: 'task_queue_type' },
                          kind: { type: 'string', id: 4 },
                          pollRequestJson: { type: 'string', id: 5, protoName: 'poll_request_json' },
                          candidatesJson: { type: 'string', id: 6, protoName: 'candidates_json' },
                        },
                      },
                      EvaluateMatchingTaskCandidatesResponse: {
                        fields: {
                          decisionsJson: { type: 'string', id: 1, protoName: 'decisions_json' },
                          queueConfigJson: { type: 'string', id: 2, protoName: 'queue_config_json' },
                        },
                      },
                      ListMatchingTaskSnapshotsRequest: {
                        fields: {
                          afterTaskId: { type: 'string', id: 1, protoName: 'after_task_id' },
                          pageSize: { type: 'int32', id: 2, protoName: 'page_size' },
                        },
                      },
                      ListMatchingTaskSnapshotsResponse: {
                        fields: {
                          snapshotsJson: { type: 'string', id: 1, protoName: 'snapshots_json' },
                        },
                      },
                      ApplyReplicationSnapshotRequest: {
                        fields: {
                          senderClusterName: { type: 'string', id: 1, protoName: 'sender_cluster_name' },
                          snapshotJson: { type: 'string', id: 2, protoName: 'snapshot_json' },
                          snapshotSequence: { type: 'int64', id: 3, protoName: 'snapshot_sequence' },
                        },
                      },
                      ApplyReplicationSnapshotResponse: {
                        fields: {
                          result: { type: 'string', id: 1 },
                        },
                      },
                      QueueTaskQueueUserDataReplicationRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          taskQueue: { type: 'string', id: 2, protoName: 'task_queue' },
                          sourceVersion: { type: 'int64', id: 3, protoName: 'source_version' },
                          dataBase64: { type: 'string', id: 4, protoName: 'data_base64' },
                        },
                      },
                      QueueTaskQueueUserDataReplicationResponse: {
                        fields: {
                          result: { type: 'string', id: 1 },
                        },
                      },
                      HandleNexusHttpRequestRequest: {
                        fields: {
                          endpointId: { type: 'string', id: 1, protoName: 'endpoint_id' },
                          service: { type: 'string', id: 2 },
                          operation: { type: 'string', id: 3 },
                          cancel: { type: 'bool', id: 4 },
                          url: { type: 'string', id: 5 },
                          headersJson: { type: 'string', id: 6, protoName: 'headers_json' },
                          body: { type: 'bytes', id: 7 },
                          namespaceName: { type: 'string', id: 8, protoName: 'namespace_name' },
                          taskQueue: { type: 'string', id: 9, protoName: 'task_queue' },
                        },
                      },
                      HandleNexusHttpRequestResponse: {
                        fields: {
                          statusCode: { type: 'int32', id: 1, protoName: 'status_code' },
                          headersJson: { type: 'string', id: 2, protoName: 'headers_json' },
                          body: { type: 'bytes', id: 3 },
                        },
                      },
                      GetNexusEndpointAuthorizationNamespaceRequest: {
                        fields: {
                          endpointId: { type: 'string', id: 1, protoName: 'endpoint_id' },
                        },
                      },
                      GetNexusEndpointAuthorizationNamespaceResponse: {
                        fields: {
                          namespace: { type: 'string', id: 1 },
                        },
                      },
                      CompleteNexusOperationFromCallbackRequest: {
                        fields: {
                          namespaceName: { type: 'string', id: 1, protoName: 'namespace_name' },
                          callbackToken: { type: 'string', id: 2, protoName: 'callback_token' },
                          operationState: { type: 'string', id: 3, protoName: 'operation_state' },
                          body: { type: 'bytes', id: 4 },
                          contentType: { type: 'string', id: 5, protoName: 'content_type' },
                          headersJson: { type: 'string', id: 6, protoName: 'headers_json' },
                        },
                      },
                      CompleteNexusOperationFromCallbackResponse: {
                        fields: {
                          success: { type: 'bool', id: 1 },
                        },
                      },
                      SignalWorkerControllerTaskAddedRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          businessId: { type: 'string', id: 2, protoName: 'business_id' },
                          taskQueue: { type: 'string', id: 3, protoName: 'task_queue' },
                          taskQueueType: { type: 'int32', id: 4, protoName: 'task_queue_type' },
                          availableAt: { type: 'int64', id: 5, protoName: 'available_at' },
                        },
                      },
                      SignalWorkerControllerTaskAddedResponse: { fields: {} },
                      RefreshWorkflowTasksRequest: {
                        fields: {
                          namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                          request: {
                            type: 'temporal.server.api.adminservice.v1.RefreshWorkflowTasksRequest',
                            id: 2,
                          },
                          archetypeId: { type: 'uint32', id: 3, protoName: 'archetype_id' },
                        },
                      },
                      RefreshWorkflowTasksResponse: { fields: {} },
                      RegisterFrontendHostRequest: {
                        fields: {
                          hostId: { type: 'string', id: 1, protoName: 'host_id' },
                          serviceAddress: { type: 'string', id: 2, protoName: 'service_address' },
                          leaseUntil: { type: 'int64', id: 3, protoName: 'lease_until' },
                        },
                      },
                      RegisterFrontendHostResponse: { fields: {} },
                      CountActiveFrontendHostsRequest: {
                        fields: { now: { type: 'int64', id: 1 } },
                      },
                      CountActiveFrontendHostsResponse: {
                        fields: { count: { type: 'int32', id: 1 } },
                      },
                      RemoveFrontendHostRequest: {
                        fields: { hostId: { type: 'string', id: 1, protoName: 'host_id' } },
                      },
                      RemoveFrontendHostResponse: { fields: {} },
                      RegisterClusterServiceMemberRequest: {
                        fields: {
                          hostId: { type: 'string', id: 1, protoName: 'host_id' },
                          role: { type: 'string', id: 2 },
                          rpcAddress: { type: 'string', id: 3, protoName: 'rpc_address' },
                          rpcPort: { type: 'int32', id: 4, protoName: 'rpc_port' },
                          sessionStartedAt: { type: 'int64', id: 5, protoName: 'session_started_at' },
                          lastHeartbeatAt: { type: 'int64', id: 6, protoName: 'last_heartbeat_at' },
                          leaseUntil: { type: 'int64', id: 7, protoName: 'lease_until' },
                        },
                      },
                      RegisterClusterServiceMemberResponse: { fields: {} },
                      RemoveClusterServiceMemberRequest: {
                        fields: { hostId: { type: 'string', id: 1, protoName: 'host_id' } },
                      },
                      RemoveClusterServiceMemberResponse: { fields: {} },
                      HistoryService: {
                        methods: {
                          RefreshWorkflowTasks: {
                            requestType: 'RefreshWorkflowTasksRequest',
                            responseType: 'RefreshWorkflowTasksResponse',
                          },
                          RecordWorkflowTaskStarted: {
                            requestType: 'RecordWorkflowTaskStartedRequest',
                            responseType: 'RecordWorkflowTaskStartedResponse',
                          },
                          PollSpeculativeWorkflowTask: {
                            requestType: 'PollSpeculativeWorkflowTaskRequest',
                            responseType: 'PollSpeculativeWorkflowTaskResponse',
                          },
                          RecordActivityTaskStarted: {
                            requestType: 'RecordActivityTaskStartedRequest',
                            responseType: 'RecordActivityTaskStartedResponse',
                          },
                          RecordNexusTaskStarted: {
                            requestType: 'RecordNexusTaskStartedRequest',
                            responseType: 'RecordNexusTaskStartedResponse',
                          },
                          PrepareMatchingPoll: {
                            requestType: 'PrepareMatchingPollRequest',
                            responseType: 'PrepareMatchingPollResponse',
                          },
                          GetPollerScalingStats: {
                            requestType: 'GetPollerScalingStatsRequest',
                            responseType: 'GetPollerScalingStatsResponse',
                          },
                          EvaluateMatchingTaskCandidates: {
                            requestType: 'EvaluateMatchingTaskCandidatesRequest',
                            responseType: 'EvaluateMatchingTaskCandidatesResponse',
                          },
                          ListMatchingTaskSnapshots: {
                            requestType: 'ListMatchingTaskSnapshotsRequest',
                            responseType: 'ListMatchingTaskSnapshotsResponse',
                          },
                          ApplyReplicationSnapshot: {
                            requestType: 'ApplyReplicationSnapshotRequest',
                            responseType: 'ApplyReplicationSnapshotResponse',
                          },
                          QueueTaskQueueUserDataReplication: {
                            requestType: 'QueueTaskQueueUserDataReplicationRequest',
                            responseType: 'QueueTaskQueueUserDataReplicationResponse',
                          },
                          HandleNexusHttpRequest: {
                            requestType: 'HandleNexusHttpRequestRequest',
                            responseType: 'HandleNexusHttpRequestResponse',
                          },
                          GetNexusEndpointAuthorizationNamespace: {
                            requestType: 'GetNexusEndpointAuthorizationNamespaceRequest',
                            responseType: 'GetNexusEndpointAuthorizationNamespaceResponse',
                          },
                          CompleteNexusOperationFromCallback: {
                            requestType: 'CompleteNexusOperationFromCallbackRequest',
                            responseType: 'CompleteNexusOperationFromCallbackResponse',
                          },
                          SignalWorkerControllerTaskAdded: {
                            requestType: 'SignalWorkerControllerTaskAddedRequest',
                            responseType: 'SignalWorkerControllerTaskAddedResponse',
                          },
                          RegisterFrontendHost: {
                            requestType: 'RegisterFrontendHostRequest',
                            responseType: 'RegisterFrontendHostResponse',
                          },
                          CountActiveFrontendHosts: {
                            requestType: 'CountActiveFrontendHostsRequest',
                            responseType: 'CountActiveFrontendHostsResponse',
                          },
                          RemoveFrontendHost: {
                            requestType: 'RemoveFrontendHostRequest',
                            responseType: 'RemoveFrontendHostResponse',
                          },
                          RegisterClusterServiceMember: {
                            requestType: 'RegisterClusterServiceMemberRequest',
                            responseType: 'RegisterClusterServiceMemberResponse',
                          },
                          RemoveClusterServiceMember: {
                            requestType: 'RemoveClusterServiceMemberRequest',
                            responseType: 'RemoveClusterServiceMemberResponse',
                          },
                        },
                      },
                    },
                  },
                },
              },
          history: {
            nested: {
              v1: {
                nested: {
                  TaskKey: {
                    fields: {
                      taskId: { type: 'int64', id: 1, protoName: 'task_id' },
                      fireTime: { type: 'google.protobuf.Timestamp', id: 2, protoName: 'fire_time' },
                    },
                  },
                  TaskRange: {
                    fields: {
                      inclusiveMinTaskKey: { type: 'temporal.server.api.history.v1.TaskKey', id: 1, protoName: 'inclusive_min_task_key' },
                      exclusiveMaxTaskKey: { type: 'temporal.server.api.history.v1.TaskKey', id: 2, protoName: 'exclusive_max_task_key' },
                    },
                  },
                },
              },
            },
          },
          cluster: {
            nested: {
              v1: {
                nested: {
                  HostInfo: {
                    fields: { identity: { type: 'string', id: 1 } },
                  },
                  RingInfo: {
                    fields: {
                      role: { type: 'string', id: 1 },
                      memberCount: { type: 'int32', id: 2, protoName: 'member_count' },
                      members: { rule: 'repeated', type: 'temporal.server.api.cluster.v1.HostInfo', id: 3 },
                    },
                  },
                  MembershipInfo: {
                    fields: {
                      currentHost: { type: 'temporal.server.api.cluster.v1.HostInfo', id: 1, protoName: 'current_host' },
                      reachableMembers: { rule: 'repeated', type: 'string', id: 2, protoName: 'reachable_members' },
                      rings: { rule: 'repeated', type: 'temporal.server.api.cluster.v1.RingInfo', id: 3 },
                    },
                  },
                  ClusterMember: {
                    fields: {
                      role: { type: 'temporal.server.api.enums.v1.ClusterMemberRole', id: 1 },
                      hostId: { type: 'string', id: 2, protoName: 'host_id' },
                      rpcAddress: { type: 'string', id: 3, protoName: 'rpc_address' },
                      rpcPort: { type: 'int32', id: 4, protoName: 'rpc_port' },
                      sessionStartTime: { type: 'google.protobuf.Timestamp', id: 5, protoName: 'session_start_time' },
                      lastHeartbitTime: { type: 'google.protobuf.Timestamp', id: 6, protoName: 'last_heartbit_time' },
                      recordExpiryTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'record_expiry_time' },
                    },
                  },
                },
              },
            },
          },
          persistence: {
            nested: {
              v1: {
                nested: {
                  IndexSearchAttributes: {
                    fields: {
                      customSearchAttributes: {
                        keyType: 'string',
                        type: 'temporal.api.enums.v1.IndexedValueType',
                        id: 1,
                        protoName: 'custom_search_attributes',
                      },
                    },
                  },
                  ClusterMetadata: {
                    fields: {
                      clusterName: { type: 'string', id: 1, protoName: 'cluster_name' },
                      historyShardCount: { type: 'int32', id: 2, protoName: 'history_shard_count' },
                      clusterId: { type: 'string', id: 3, protoName: 'cluster_id' },
                      versionInfo: { type: 'temporal.api.version.v1.VersionInfo', id: 4, protoName: 'version_info' },
                      indexSearchAttributes: {
                        keyType: 'string',
                        type: 'temporal.server.api.persistence.v1.IndexSearchAttributes',
                        id: 5,
                        protoName: 'index_search_attributes',
                      },
                      clusterAddress: { type: 'string', id: 6, protoName: 'cluster_address' },
                      httpAddress: { type: 'string', id: 13, protoName: 'http_address' },
                      failoverVersionIncrement: { type: 'int64', id: 7, protoName: 'failover_version_increment' },
                      initialFailoverVersion: { type: 'int64', id: 8, protoName: 'initial_failover_version' },
                      isGlobalNamespaceEnabled: { type: 'bool', id: 9, protoName: 'is_global_namespace_enabled' },
                      isConnectionEnabled: { type: 'bool', id: 10, protoName: 'is_connection_enabled' },
                      useClusterIdMembership: { type: 'bool', id: 11, protoName: 'use_cluster_id_membership' },
                      tags: { keyType: 'string', type: 'string', id: 12 },
                      isReplicationEnabled: { type: 'bool', id: 14, protoName: 'is_replication_enabled' },
                    },
                  },
                  ShardInfo: {
                    fields: {
                      shardId: { type: 'int32', id: 1, protoName: 'shard_id' },
                      rangeId: { type: 'int64', id: 2, protoName: 'range_id' },
                      owner: { type: 'string', id: 3 },
                    },
                  },
                  AllocatedTaskInfo: {
                    fields: {
                      data: { type: 'temporal.server.api.persistence.v1.TaskInfo', id: 1 },
                      taskId: { type: 'int64', id: 2, protoName: 'task_id' },
                      taskPass: { type: 'int64', id: 3, protoName: 'task_pass' },
                    },
                  },
                  TaskInfo: {
                    fields: {
                      namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                      workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                      runId: { type: 'string', id: 3, protoName: 'run_id' },
                      scheduledEventId: { type: 'int64', id: 4, protoName: 'scheduled_event_id' },
                      createTime: { type: 'google.protobuf.Timestamp', id: 5, protoName: 'create_time' },
                      expiryTime: { type: 'google.protobuf.Timestamp', id: 6, protoName: 'expiry_time' },
                      priority: { type: 'temporal.api.common.v1.Priority', id: 10 },
                    },
                  },
                  ActivityInfo: {
                    fields: {
                      startedEventId: { type: 'int64', id: 5, protoName: 'started_event_id' },
                      startedTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'started_time' },
                      activityId: { type: 'string', id: 8, protoName: 'activity_id' },
                      requestId: { type: 'string', id: 9, protoName: 'request_id' },
                      scheduleToStartTimeout: { type: 'google.protobuf.Duration', id: 10, protoName: 'schedule_to_start_timeout' },
                      scheduleToCloseTimeout: { type: 'google.protobuf.Duration', id: 11, protoName: 'schedule_to_close_timeout' },
                      startToCloseTimeout: { type: 'google.protobuf.Duration', id: 12, protoName: 'start_to_close_timeout' },
                      heartbeatTimeout: { type: 'google.protobuf.Duration', id: 13, protoName: 'heartbeat_timeout' },
                      cancelRequested: { type: 'bool', id: 14, protoName: 'cancel_requested' },
                      attempt: { type: 'int32', id: 17 },
                      taskQueue: { type: 'string', id: 18, protoName: 'task_queue' },
                      startedIdentity: { type: 'string', id: 19, protoName: 'started_identity' },
                      scheduledEventId: { type: 'int64', id: 30, protoName: 'scheduled_event_id' },
                      activityType: { type: 'temporal.api.common.v1.ActivityType', id: 34, protoName: 'activity_type' },
                    },
                  },
                  TimerInfo: {
                    fields: {
                      startedEventId: { type: 'int64', id: 2, protoName: 'started_event_id' },
                      expiryTime: { type: 'google.protobuf.Timestamp', id: 3, protoName: 'expiry_time' },
                      timerId: { type: 'string', id: 5, protoName: 'timer_id' },
                    },
                  },
                  ChildExecutionInfo: {
                    fields: {
                      startedEventId: { type: 'int64', id: 3, protoName: 'started_event_id' },
                      startedWorkflowId: { type: 'string', id: 5, protoName: 'started_workflow_id' },
                      startedRunId: { type: 'string', id: 6, protoName: 'started_run_id' },
                      createRequestId: { type: 'string', id: 8, protoName: 'create_request_id' },
                      namespace: { type: 'string', id: 9 },
                      workflowTypeName: { type: 'string', id: 10, protoName: 'workflow_type_name' },
                      parentClosePolicy: { type: 'temporal.api.enums.v1.ParentClosePolicy', id: 11, protoName: 'parent_close_policy' },
                      initiatedEventId: { type: 'int64', id: 12, protoName: 'initiated_event_id' },
                      namespaceId: { type: 'string', id: 14, protoName: 'namespace_id' },
                    },
                  },
                  RequestCancelInfo: {
                    fields: {
                      cancelRequestId: { type: 'string', id: 3, protoName: 'cancel_request_id' },
                      initiatedEventId: { type: 'int64', id: 4, protoName: 'initiated_event_id' },
                    },
                  },
                  SignalInfo: {
                    fields: {
                      requestId: { type: 'string', id: 3, protoName: 'request_id' },
                      initiatedEventId: { type: 'int64', id: 7, protoName: 'initiated_event_id' },
                    },
                  },
                  WorkflowMutableState: {
                    fields: {
                      activityInfos: { keyType: 'int64', type: 'temporal.server.api.persistence.v1.ActivityInfo', id: 1, protoName: 'activity_infos' },
                      timerInfos: { keyType: 'string', type: 'temporal.server.api.persistence.v1.TimerInfo', id: 2, protoName: 'timer_infos' },
                      childExecutionInfos: { keyType: 'int64', type: 'temporal.server.api.persistence.v1.ChildExecutionInfo', id: 3, protoName: 'child_execution_infos' },
                      requestCancelInfos: { keyType: 'int64', type: 'temporal.server.api.persistence.v1.RequestCancelInfo', id: 4, protoName: 'request_cancel_infos' },
                      signalInfos: { keyType: 'int64', type: 'temporal.server.api.persistence.v1.SignalInfo', id: 5, protoName: 'signal_infos' },
                      signalRequestedIds: { rule: 'repeated', type: 'string', id: 6, protoName: 'signal_requested_ids' },
                      executionInfo: { type: 'temporal.server.api.persistence.v1.WorkflowExecutionInfo', id: 7, protoName: 'execution_info' },
                      executionState: { type: 'temporal.server.api.persistence.v1.WorkflowExecutionState', id: 8, protoName: 'execution_state' },
                      nextEventId: { type: 'int64', id: 9, protoName: 'next_event_id' },
                    },
                  },
                  StorageUsage: {
                    fields: {
                      mutableStateByteSeconds: { type: 'int64', id: 1, protoName: 'mutable_state_byte_seconds' },
                      historyByteSeconds: { type: 'int64', id: 2, protoName: 'history_byte_seconds' },
                    },
                  },
                },
              },
            },
          },
          namespace: {
            nested: {
              v1: {
                nested: {
                  NamespaceCacheInfo: {
                    fields: {
                      itemsInCacheByIdCount: { type: 'int64', id: 1, protoName: 'items_in_cache_by_id_count' },
                      itemsInCacheByNameCount: { type: 'int64', id: 2, protoName: 'items_in_cache_by_name_count' },
                    },
                  },
                },
              },
            },
          },
          health: {
            nested: {
              v1: {
                nested: {
                  HealthCheck: {
                    fields: {
                      checkType: { type: 'string', id: 1, protoName: 'check_type' },
                      state: { type: 'temporal.server.api.enums.v1.HealthState', id: 2 },
                      value: { type: 'double', id: 3 },
                      threshold: { type: 'double', id: 4 },
                      message: { type: 'string', id: 5 },
                      enforced: { type: 'bool', id: 6 },
                    },
                  },
                  HostHealthDetail: {
                    fields: {
                      address: { type: 'string', id: 1 },
                      state: { type: 'temporal.server.api.enums.v1.HealthState', id: 2 },
                      checks: { rule: 'repeated', type: 'temporal.server.api.health.v1.HealthCheck', id: 3 },
                      unenforcedState: { type: 'temporal.server.api.enums.v1.HealthState', id: 4, protoName: 'unenforced_state' },
                    },
                  },
                  ServiceHealthDetail: {
                    fields: {
                      service: { type: 'string', id: 1 },
                      state: { type: 'temporal.server.api.enums.v1.HealthState', id: 2 },
                      hosts: { rule: 'repeated', type: 'temporal.server.api.health.v1.HostHealthDetail', id: 3 },
                      message: { type: 'string', id: 4 },
                      unenforcedState: { type: 'temporal.server.api.enums.v1.HealthState', id: 5, protoName: 'unenforced_state' },
                    },
                  },
                },
              },
            },
          },
          enums: {
            nested: {
              v1: {
                nested: {
                  HealthState: {
                    values: {
                      HEALTH_STATE_UNSPECIFIED: 0,
                      HEALTH_STATE_SERVING: 1,
                      HEALTH_STATE_NOT_SERVING: 2,
                      HEALTH_STATE_DECLINED_SERVING: 3,
                      HEALTH_STATE_INTERNAL_ERROR: 4,
                    },
                  },
                  ClusterMemberRole: {
                    values: {
                      CLUSTER_MEMBER_ROLE_UNSPECIFIED: 0,
                      CLUSTER_MEMBER_ROLE_FRONTEND: 1,
                      CLUSTER_MEMBER_ROLE_HISTORY: 2,
                      CLUSTER_MEMBER_ROLE_MATCHING: 3,
                      CLUSTER_MEMBER_ROLE_WORKER: 4,
                    },
                  },
                  TaskType: {
                    values: {
                      TASK_TYPE_UNSPECIFIED: 0,
                      TASK_TYPE_REPLICATION_HISTORY: 1,
                      TASK_TYPE_REPLICATION_SYNC_ACTIVITY: 2,
                      TASK_TYPE_TRANSFER_WORKFLOW_TASK: 3,
                      TASK_TYPE_TRANSFER_ACTIVITY_TASK: 4,
                      TASK_TYPE_TRANSFER_CLOSE_EXECUTION: 5,
                      TASK_TYPE_TRANSFER_CANCEL_EXECUTION: 6,
                      TASK_TYPE_TRANSFER_START_CHILD_EXECUTION: 7,
                      TASK_TYPE_TRANSFER_SIGNAL_EXECUTION: 8,
                      TASK_TYPE_TRANSFER_RESET_WORKFLOW: 10,
                      TASK_TYPE_WORKFLOW_TASK_TIMEOUT: 12,
                      TASK_TYPE_ACTIVITY_TIMEOUT: 13,
                      TASK_TYPE_USER_TIMER: 14,
                      TASK_TYPE_WORKFLOW_RUN_TIMEOUT: 15,
                      TASK_TYPE_DELETE_HISTORY_EVENT: 16,
                      TASK_TYPE_ACTIVITY_RETRY_TIMER: 17,
                      TASK_TYPE_WORKFLOW_BACKOFF_TIMER: 18,
                      TASK_TYPE_VISIBILITY_START_EXECUTION: 19,
                      TASK_TYPE_VISIBILITY_UPSERT_EXECUTION: 20,
                      TASK_TYPE_VISIBILITY_CLOSE_EXECUTION: 21,
                      TASK_TYPE_VISIBILITY_DELETE_EXECUTION: 22,
                      TASK_TYPE_TRANSFER_DELETE_EXECUTION: 24,
                      TASK_TYPE_REPLICATION_SYNC_WORKFLOW_STATE: 25,
                      TASK_TYPE_ARCHIVAL_ARCHIVE_EXECUTION: 26,
                      TASK_TYPE_STATE_MACHINE_OUTBOUND: 27,
                      TASK_TYPE_STATE_MACHINE_TIMER: 28,
                      TASK_TYPE_WORKFLOW_EXECUTION_TIMEOUT: 29,
                      TASK_TYPE_REPLICATION_SYNC_HSM: 30,
                      TASK_TYPE_REPLICATION_SYNC_VERSIONED_TRANSITION: 31,
                      TASK_TYPE_CHASM_PURE: 32,
                      TASK_TYPE_CHASM: 33,
                      TASK_TYPE_REPLICATION_DELETE_EXECUTION: 34,
                      TASK_TYPE_WORKER_COMMANDS: 35,
                      TASK_TYPE_TIMESKIPPING_TIMER: 36,
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
});
protoRoot.resolveAll();
const matchingService = protoRoot.lookupService('server.api.matchingservice.v1.MatchingService');
const historyService = protoRoot.lookupService('server.api.historyservice.v1.HistoryService');
const adminService = protoRoot.lookupService('server.api.adminservice.v1.AdminService');
const testService = protoRoot.lookupService('temporal.api.testservice.v1.TestService');
const healthRoot = temporalProtoRoot as unknown as MutableProtoNamespace;
const healthNamespace = (temporalProtoRoot as unknown as {
  grpc: { health: { v1: MutableProtoNamespace } };
}).grpc.health.v1;
healthNamespace.addJSON({
  HealthListRequest: { fields: {} },
  HealthListResponse: {
    fields: {
      statuses: { keyType: 'string', type: 'HealthCheckResponse', id: 1 },
    },
  },
});
healthRoot.resolveAll();
const grpcHealthService = healthRoot.lookupService('grpc.health.v1.Health');

function createServiceDefinition(reflection: ProtoServiceReflection): ServiceDefinition {
  const definition: Record<string, MethodDefinition<unknown, unknown>> = {};
  for (const method of Object.values(reflection.methods)) {
    const requestType = reflection.parent!.lookupType(method.requestType) as unknown as ProtobufMessageType;
    const responseType = reflection.parent!.lookupType(method.responseType) as unknown as ProtobufMessageType;
    definition[method.name[0]!.toLowerCase() + method.name.slice(1)] = {
      path: `/${reflection.fullName.replace(/^\./, '')}/${method.name}`,
      requestStream: method.requestStream ?? false,
      responseStream: method.responseStream ?? false,
      requestSerialize: value => Buffer.from(requestType.encode(value).finish()),
      requestDeserialize: value => requestType.decode(value),
      responseSerialize: value => Buffer.from(responseType.encode(value).finish()),
      responseDeserialize: value => responseType.decode(value),
      originalName: method.name,
    };
  }
  return definition as ServiceDefinition;
}

export const workflowServiceDefinition = createServiceDefinition(service);
export const operatorServiceDefinition = createServiceDefinition(operatorService);
export const matchingServiceDefinition = createServiceDefinition(matchingService);
export const historyServiceDefinition = createServiceDefinition(historyService);
export const adminServiceDefinition = createServiceDefinition(adminService);
export const testServiceDefinition = createServiceDefinition(testService);
const healthDefinition = createServiceDefinition(grpcHealthService) as Record<string, MethodDefinition<unknown, unknown>>;
const healthListRequestType = grpcHealthService.parent.lookupType('HealthListRequest') as unknown as ProtobufMessageType;
const healthListResponseType = grpcHealthService.parent.lookupType('HealthListResponse') as unknown as ProtobufMessageType;
healthDefinition.list = {
  path: '/grpc.health.v1.Health/List',
  requestStream: false,
  responseStream: false,
  requestSerialize: value => Buffer.from(healthListRequestType.encode(value).finish()),
  requestDeserialize: value => healthListRequestType.decode(value),
  responseSerialize: value => Buffer.from(healthListResponseType.encode(value).finish()),
  responseDeserialize: value => healthListResponseType.decode(value),
  originalName: 'List',
};
export const healthServiceDefinition = healthDefinition as ServiceDefinition;
