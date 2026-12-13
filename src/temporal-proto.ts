import { createRequire } from 'node:module';

type TemporalProtoModule = typeof import('@temporalio/proto');

const requireFromHere = createRequire(import.meta.url);

/**
 * protobufjs gives each message a setter for its oneof's name, which the generated decoder calls for every field of
 * a oneof it reads. The stock setter runs `delete` on each other field of the oneof whether the message holds it or
 * not: about 50 deletes per HistoryEvent, since `attributes` lists every event type, which was about 15% of the CPU
 * time of `npm run bench`. This setter deletes only the fields the message holds; protobufjs assigns them, so they
 * are enumerable own properties, and `delete` removes own properties only, so the result is the same. It must be
 * installed before any message constructor is built: protobufjs builds them lazily, at a type's first use, and none
 * is used before this module finishes loading.
 */
function installFastOneofSetter(): void {
  const util = createRequire(requireFromHere.resolve('@temporalio/proto'))('protobufjs/minimal').util as {
    oneOfSetter(fieldNames: string[]): (this: Record<string, unknown>, name: string) => void;
  };
  util.oneOfSetter = (fieldNames: string[]) => {
    if (fieldNames.length <= 8) {
      return function setSmallOneof(this: Record<string, unknown>, name: string): void {
        for (const fieldName of fieldNames) {
          if (fieldName !== name && Object.hasOwn(this, fieldName)) delete this[fieldName];
        }
      };
    }
    // A message holds a few fields, so for a large oneof scan those rather than every field of the oneof.
    const oneofFields = new Set(fieldNames);
    return function setLargeOneof(this: Record<string, unknown>, name: string): void {
      for (const fieldName of Object.keys(this)) {
        if (fieldName !== name && oneofFields.has(fieldName)) delete this[fieldName];
      }
    };
  };
}

installFastOneofSetter();

const temporalProto = requireFromHere('@temporalio/proto') as TemporalProtoModule;

export const temporal = temporalProto.temporal;
export const temporalProtoRoot = temporalProto;

interface RuntimeField {
  constructor: new (name: string, id: number, type: string, rule?: string) => RuntimeField;
}

interface RuntimeMessageType {
  fields: Record<string, RuntimeField>;
  add(field: RuntimeField): unknown;
}

interface RuntimeNamespace {
  nested?: Record<string, unknown>;
  addJSON(descriptor: Record<string, unknown>): unknown;
}

interface RuntimeEnum {
  values: Record<string, number | undefined>;
  add(name: string, id: number): unknown;
}

interface RuntimeTemporalRoot {
  api: {
    addJSON(descriptor: Record<string, unknown>): unknown;
    nested?: Record<string, unknown>;
  };
  lookupType(name: string): RuntimeMessageType;
  resolveAll(): unknown;
}

function addFieldIfMissing(
  root: RuntimeTemporalRoot,
  typeName: string,
  fieldName: string,
  fieldId: number,
  fieldType: string,
  fieldRule?: string,
): void {
  const message = root.lookupType(typeName);
  if (message.fields[fieldName]) return;
  const sampleField = Object.values(message.fields)[0] ??
    root.lookupType('temporal.api.common.v1.WorkflowExecution').fields.workflowId;
  if (!sampleField) throw new Error(`Unable to construct protobuf field ${typeName}.${fieldName}`);
  message.add(new sampleField.constructor(fieldName, fieldId, fieldType, fieldRule));
}

function installHistoryWorkflowTaskControlQueueProtoCompat(root: RuntimeTemporalRoot): void {
  addFieldIfMissing(
    root,
    'temporal.api.history.v1.WorkflowTaskStartedEventAttributes',
    'workerControlTaskQueue',
    1000,
    'string',
  );
}

function installWorkerActivityReportingProtoCompat(root: RuntimeTemporalRoot): void {
  const api = root.api as unknown as RuntimeNamespace;
  const worker = api.nested?.worker as RuntimeNamespace | undefined;
  const workerV1 = worker?.nested?.v1 as RuntimeNamespace | undefined;
  const enums = api.nested?.enums as RuntimeNamespace | undefined;
  const enumsV1 = enums?.nested?.v1 as RuntimeNamespace | undefined;
  if (!workerV1 || !enumsV1) throw new Error('Worker activity reporting protobuf namespaces are missing');

  const workerMessages: Record<string, unknown> = {
    WorkerActivityInfo: {
      oneofs: { report: { oneof: ['delta'] } },
      fields: { delta: { type: 'temporal.api.worker.v1.TaskBindingDelta', id: 1 } },
    },
    TaskBindingDelta: {
      fields: { bindings: { rule: 'repeated', type: 'temporal.api.worker.v1.TaskBinding', id: 1 } },
    },
    TaskBinding: {
      fields: {
        operation: { type: 'Operation', id: 1 },
        taskToken: { type: 'bytes', id: 2 },
      },
      nested: {
        Operation: { values: { OPERATION_UNSPECIFIED: 0, OPERATION_ADD: 1, OPERATION_REMOVE: 2 } },
      },
    },
    HeartbeatVersion: {
      fields: {
        currentVersion: { type: 'int64', id: 1, protoName: 'current_version' },
        lastAckToken: { type: 'bytes', id: 2, protoName: 'last_ack_token' },
      },
    },
  };
  const existingWorkerMessages = workerV1.nested ?? {};
  const missingWorkerMessages = Object.fromEntries(Object.entries(workerMessages)
    .filter(([name]) => !existingWorkerMessages[name]));
  if (Object.keys(missingWorkerMessages).length) workerV1.addJSON(missingWorkerMessages);

  const status = enumsV1.nested?.WorkerHeartbeatStatus as RuntimeEnum | undefined;
  if (!status) {
    enumsV1.addJSON({ WorkerHeartbeatStatus: { values: {
      WORKER_HEARTBEAT_STATUS_UNSPECIFIED: 0,
      WORKER_HEARTBEAT_STATUS_ACCEPTED: 1,
    } } });
  } else if (status.values.WORKER_HEARTBEAT_STATUS_ACCEPTED === undefined) {
    status.add('WORKER_HEARTBEAT_STATUS_ACCEPTED', 1);
  }

  addFieldIfMissing(
    root,
    'temporal.api.namespace.v1.NamespaceInfo.Capabilities',
    'automaticActivityRescheduling',
    20,
    'bool',
  );
  addFieldIfMissing(
    root,
    'temporal.api.worker.v1.WorkerHeartbeat',
    'activityInfo',
    27,
    'temporal.api.worker.v1.WorkerActivityInfo',
  );
  addFieldIfMissing(
    root,
    'temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest',
    'version',
    5,
    'temporal.api.worker.v1.HeartbeatVersion',
  );
  addFieldIfMissing(
    root,
    'temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest',
    'heartbeatTimeout',
    6,
    'google.protobuf.Duration',
  );
  addFieldIfMissing(
    root,
    'temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse',
    'status',
    1,
    'temporal.api.enums.v1.WorkerHeartbeatStatus',
  );
  addFieldIfMissing(
    root,
    'temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse',
    'ackToken',
    2,
    'bytes',
  );
}

const durationType = 'google.protobuf.Duration';
const timestampType = 'google.protobuf.Timestamp';

/**
 * Server-internal messages shared by AdminService RPCs and Cassandra mutable-state records.
 * Each message is registered exactly once here: protobufjs rejects a second definition of the
 * same name, so modules must never redeclare these types in their own `addJSON` blocks.
 * Field numbers follow Temporal's `temporal/server/api` protobuf definitions.
 */
function installServerPersistenceProto(root: RuntimeTemporalRoot): void {
  (root as unknown as RuntimeNamespace).addJSON({
    server: {
      nested: {
        api: {
          nested: {
            enums: {
              nested: {
                v1: {
                  nested: {
                    WorkflowExecutionState: {
                      values: {
                        WORKFLOW_EXECUTION_STATE_UNSPECIFIED: 0,
                        WORKFLOW_EXECUTION_STATE_CREATED: 1,
                        WORKFLOW_EXECUTION_STATE_RUNNING: 2,
                        WORKFLOW_EXECUTION_STATE_COMPLETED: 3,
                        WORKFLOW_EXECUTION_STATE_ZOMBIE: 4,
                        WORKFLOW_EXECUTION_STATE_VOID: 5,
                        WORKFLOW_EXECUTION_STATE_CORRUPTED: 6,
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
                    VersionHistoryItem: {
                      fields: {
                        eventId: { type: 'int64', id: 1, protoName: 'event_id' },
                        version: { type: 'int64', id: 2 },
                      },
                    },
                    VersionHistory: {
                      fields: {
                        branchToken: { type: 'bytes', id: 1, protoName: 'branch_token' },
                        items: { rule: 'repeated', type: 'temporal.server.api.history.v1.VersionHistoryItem', id: 2 },
                      },
                    },
                    VersionHistories: {
                      fields: {
                        currentVersionHistoryIndex: { type: 'int32', id: 1, protoName: 'current_version_history_index' },
                        histories: { rule: 'repeated', type: 'temporal.server.api.history.v1.VersionHistory', id: 2 },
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
                    ExecutionStats: {
                      fields: {
                        historySize: { type: 'int64', id: 1, protoName: 'history_size' },
                      },
                    },
                    WorkflowExecutionInfo: {
                      fields: {
                        namespaceId: { type: 'string', id: 1, protoName: 'namespace_id' },
                        workflowId: { type: 'string', id: 2, protoName: 'workflow_id' },
                        taskQueue: { type: 'string', id: 9, protoName: 'task_queue' },
                        workflowTypeName: { type: 'string', id: 10, protoName: 'workflow_type_name' },
                        workflowExecutionTimeout: { type: durationType, id: 11, protoName: 'workflow_execution_timeout' },
                        workflowRunTimeout: { type: durationType, id: 12, protoName: 'workflow_run_timeout' },
                        defaultWorkflowTaskTimeout: { type: durationType, id: 13, protoName: 'default_workflow_task_timeout' },
                        lastFirstEventId: { type: 'int64', id: 18, protoName: 'last_first_event_id' },
                        lastCompletedWorkflowTaskStartedEventId: {
                          type: 'int64', id: 19, protoName: 'last_completed_workflow_task_started_event_id',
                        },
                        startTime: { type: timestampType, id: 20, protoName: 'start_time' },
                        lastUpdateTime: { type: timestampType, id: 21, protoName: 'last_update_time' },
                        workflowTaskScheduledEventId: { type: 'int64', id: 23, protoName: 'workflow_task_scheduled_event_id' },
                        workflowTaskStartedEventId: { type: 'int64', id: 24, protoName: 'workflow_task_started_event_id' },
                        workflowTaskTimeout: { type: durationType, id: 25, protoName: 'workflow_task_timeout' },
                        workflowTaskAttempt: { type: 'int32', id: 26, protoName: 'workflow_task_attempt' },
                        workflowTaskStartedTime: { type: timestampType, id: 27, protoName: 'workflow_task_started_time' },
                        workflowTaskScheduledTime: { type: timestampType, id: 28, protoName: 'workflow_task_scheduled_time' },
                        cancelRequested: { type: 'bool', id: 29, protoName: 'cancel_requested' },
                        workflowTaskRequestId: { type: 'string', id: 31, protoName: 'workflow_task_request_id' },
                        cancelRequestId: { type: 'string', id: 32, protoName: 'cancel_request_id' },
                        stickyTaskQueue: { type: 'string', id: 33, protoName: 'sticky_task_queue' },
                        stickyScheduleToStartTimeout: { type: durationType, id: 34, protoName: 'sticky_schedule_to_start_timeout' },
                        attempt: { type: 'int32', id: 35 },
                        retryInitialInterval: { type: durationType, id: 36, protoName: 'retry_initial_interval' },
                        retryMaximumInterval: { type: durationType, id: 37, protoName: 'retry_maximum_interval' },
                        retryMaximumAttempts: { type: 'int32', id: 38, protoName: 'retry_maximum_attempts' },
                        retryBackoffCoefficient: { type: 'double', id: 39, protoName: 'retry_backoff_coefficient' },
                        workflowExecutionExpirationTime: {
                          type: timestampType, id: 40, protoName: 'workflow_execution_expiration_time',
                        },
                        retryNonRetryableErrorTypes: {
                          rule: 'repeated', type: 'string', id: 41, protoName: 'retry_non_retryable_error_types',
                        },
                        hasRetryPolicy: { type: 'bool', id: 42, protoName: 'has_retry_policy' },
                        cronSchedule: { type: 'string', id: 43, protoName: 'cron_schedule' },
                        signalCount: { type: 'int64', id: 46, protoName: 'signal_count' },
                        searchAttributes: {
                          keyType: 'string', type: 'temporal.api.common.v1.Payload', id: 52, protoName: 'search_attributes',
                        },
                        memo: { keyType: 'string', type: 'temporal.api.common.v1.Payload', id: 53 },
                        versionHistories: {
                          type: 'temporal.server.api.history.v1.VersionHistories', id: 54, protoName: 'version_histories',
                        },
                        executionStats: {
                          type: 'temporal.server.api.persistence.v1.ExecutionStats', id: 56, protoName: 'execution_stats',
                        },
                        stateTransitionCount: { type: 'int64', id: 59, protoName: 'state_transition_count' },
                        executionTime: { type: timestampType, id: 60, protoName: 'execution_time' },
                        closeTime: { type: timestampType, id: 66, protoName: 'close_time' },
                        activityCount: { type: 'int64', id: 71, protoName: 'activity_count' },
                        childExecutionCount: { type: 'int64', id: 72, protoName: 'child_execution_count' },
                        userTimerCount: { type: 'int64', id: 73, protoName: 'user_timer_count' },
                        requestCancelExternalCount: { type: 'int64', id: 74, protoName: 'request_cancel_external_count' },
                        signalExternalCount: { type: 'int64', id: 75, protoName: 'signal_external_count' },
                        updateCount: { type: 'int64', id: 77, protoName: 'update_count' },
                        workflowTaskAttemptsSinceLastSuccess: {
                          type: 'int32', id: 111, protoName: 'workflow_task_attempts_since_last_success',
                        },
                        workflowTaskHeartbeatStartedAt: {
                          type: timestampType, id: 200, protoName: 'workflow_task_heartbeat_started_at',
                        },
                      },
                    },
                    WorkflowExecutionState: {
                      fields: {
                        createRequestId: { type: 'string', id: 1, protoName: 'create_request_id' },
                        runId: { type: 'string', id: 2, protoName: 'run_id' },
                        state: { type: 'temporal.server.api.enums.v1.WorkflowExecutionState', id: 3 },
                        status: { type: 'temporal.api.enums.v1.WorkflowExecutionStatus', id: 4 },
                        startTime: { type: timestampType, id: 6, protoName: 'start_time' },
                        firstExecutionRunId: { type: 'string', id: 8, protoName: 'first_execution_run_id' },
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
}

function installTemporalProtoCompat(): void {
  const root = temporal as unknown as RuntimeTemporalRoot;
  addFieldIfMissing(
    root,
    'temporal.api.workflow.v1.WorkflowExecutionOptions',
    'completionCallbacks',
    4,
    'temporal.api.common.v1.Callback',
    'repeated',
  );
  installHistoryWorkflowTaskControlQueueProtoCompat(root);
  installWorkerActivityReportingProtoCompat(root);
  installServerPersistenceProto(root);
  (root.api as unknown as RuntimeNamespace).addJSON({
    nexusservices: {
      nested: {
        workerservice: {
          nested: {
            v1: {
              nested: {
                ExecuteCommandsRequest: {
                  fields: {
                    commands: { rule: 'repeated', type: 'temporal.api.worker.v1.WorkerCommand', id: 1 },
                  },
                },
                ExecuteCommandsResponse: {
                  fields: {
                    results: { rule: 'repeated', type: 'temporal.api.worker.v1.WorkerCommandResult', id: 1 },
                  },
                },
              },
            },
          },
        },
      },
    },
  });
  root.resolveAll();
}

installTemporalProtoCompat();

const lookupTemporalType = (temporal as unknown as {
  lookupType(typeName: string): unknown;
}).lookupType.bind(temporal);

const workerCommandsRequest = lookupTemporalType('temporal.api.nexusservices.workerservice.v1.ExecuteCommandsRequest') as {
  encode(value: { commands: Record<string, unknown>[] }): { finish(): Uint8Array };
};

const workerCommandsResponse = lookupTemporalType('temporal.api.nexusservices.workerservice.v1.ExecuteCommandsResponse') as {
  decode(value: Uint8Array): { results: unknown[] };
};

export const workerCommandsProto = {
  ExecuteCommandsRequest: workerCommandsRequest,
  ExecuteCommandsResponse: workerCommandsResponse,
};
