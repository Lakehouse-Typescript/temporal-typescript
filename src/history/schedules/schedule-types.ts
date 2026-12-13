import type { google, temporal as TemporalProto } from '@temporalio/proto';
import type { OutgoingRequest, ProtoMessage } from '../../transport/proto-types.js';

export type { Int64Like, Long, OutgoingRequest, ProtoMessage } from '../../transport/proto-types.js';

export type DurationMessage = ProtoMessage<google.protobuf.IDuration>;
export type TimestampMessage = ProtoMessage<google.protobuf.ITimestamp>;
export type PayloadMessage = ProtoMessage<TemporalProto.api.common.v1.IPayload>;
export type PayloadsMessage = ProtoMessage<TemporalProto.api.common.v1.IPayloads>;
export type FailureMessage = ProtoMessage<TemporalProto.api.failure.v1.IFailure>;
export type SearchAttributesMessage = ProtoMessage<TemporalProto.api.common.v1.ISearchAttributes>;
export type WorkflowExecutionMessage = ProtoMessage<TemporalProto.api.common.v1.IWorkflowExecution>;
export type TimeSkippingConfigMessage = ProtoMessage<TemporalProto.api.common.v1.ITimeSkippingConfig>;
export type TimeSkippingInfoMessage = ProtoMessage<TemporalProto.api.common.v1.ITimeSkippingInfo>;

export type ScheduleSpecMessage = ProtoMessage<TemporalProto.api.schedule.v1.IScheduleSpec>;
export type SchedulePoliciesMessage = ProtoMessage<TemporalProto.api.schedule.v1.ISchedulePolicies>;
export type ScheduleStateMessage = ProtoMessage<TemporalProto.api.schedule.v1.IScheduleState>;
export type ScheduleInfoMessage = ProtoMessage<TemporalProto.api.schedule.v1.IScheduleInfo>;
export type ScheduleActionResultMessage = ProtoMessage<TemporalProto.api.schedule.v1.IScheduleActionResult>;
export type SchedulePatchMessage = ProtoMessage<TemporalProto.api.schedule.v1.ISchedulePatch>;
export type CalendarSpecMessage = ProtoMessage<TemporalProto.api.schedule.v1.ICalendarSpec>;
export type StructuredCalendarSpecMessage = ProtoMessage<TemporalProto.api.schedule.v1.IStructuredCalendarSpec>;
export type RangeMessage = ProtoMessage<TemporalProto.api.schedule.v1.IRange>;
export type IntervalSpecMessage = ProtoMessage<TemporalProto.api.schedule.v1.IIntervalSpec>;

/**
 * The `NewWorkflowExecutionInfo` a schedule starts. `timeSkippingConfig` is a server extension the
 * published proto does not declare, so protobufjs drops it when a schedule is persisted; it is only
 * present on actions that never went through an encode/decode round trip.
 */
export type ScheduleStartWorkflowAction = ProtoMessage<TemporalProto.api.workflow.v1.INewWorkflowExecutionInfo> & {
  timeSkippingConfig?: TimeSkippingConfigMessage | null;
};

type ScheduleActionMessage = ProtoMessage<TemporalProto.api.schedule.v1.IScheduleAction>;

/** A `Schedule` message whose start-workflow action may carry the time-skipping extension. */
export type ScheduleMessage = Omit<ProtoMessage<TemporalProto.api.schedule.v1.ISchedule>, 'action'> & {
  action?: (Omit<ScheduleActionMessage, 'startWorkflow'> & {
    startWorkflow?: ScheduleStartWorkflowAction | null;
  }) | null;
};

export type CreateScheduleRequest = Omit<ProtoMessage<TemporalProto.api.workflowservice.v1.ICreateScheduleRequest>,
  'schedule'> & { schedule?: ScheduleMessage | null };
export type DescribeScheduleRequest = ProtoMessage<TemporalProto.api.workflowservice.v1.IDescribeScheduleRequest>;
export type UpdateScheduleRequest = Omit<ProtoMessage<TemporalProto.api.workflowservice.v1.IUpdateScheduleRequest>,
  'schedule'> & { schedule?: ScheduleMessage | null };
export type PatchScheduleRequest = ProtoMessage<TemporalProto.api.workflowservice.v1.IPatchScheduleRequest>;
export type ListScheduleMatchingTimesRequest =
  ProtoMessage<TemporalProto.api.workflowservice.v1.IListScheduleMatchingTimesRequest>;
export type DeleteScheduleRequest = ProtoMessage<TemporalProto.api.workflowservice.v1.IDeleteScheduleRequest>;
export type ListSchedulesRequest = ProtoMessage<TemporalProto.api.workflowservice.v1.IListSchedulesRequest>;
export type CountSchedulesRequest = ProtoMessage<TemporalProto.api.workflowservice.v1.ICountSchedulesRequest>;

/** The StartWorkflowExecution request the schedule processor issues for each scheduled action. */
export type ScheduledWorkflowStartRequest =
  OutgoingRequest<ProtoMessage<TemporalProto.api.workflowservice.v1.IStartWorkflowExecutionRequest>>;
/** The RequestCancelWorkflowExecution request issued for overlap policy CANCEL_OTHER. */
export type ScheduledWorkflowCancelRequest =
  OutgoingRequest<ProtoMessage<TemporalProto.api.workflowservice.v1.IRequestCancelWorkflowExecutionRequest>>;
