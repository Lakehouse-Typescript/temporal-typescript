import type { WorkflowHistoryLimitKind } from '../domain.js';
import { monotonicNow } from '../timers.js';

export interface WorkflowHistoryLimits {
  sizeWarnBytes: number;
  sizeErrorBytes: number;
  sizeSuggestContinueAsNewBytes: number;
  countWarn: number;
  countError: number;
  countSuggestContinueAsNew: number;
}

export type WorkflowHistoryLimitOverrides = Partial<WorkflowHistoryLimits>;
export type WorkflowHistoryLimitsProvider = (namespaceName: string) => WorkflowHistoryLimits;

export const defaultWorkflowHistoryLimits: Readonly<WorkflowHistoryLimits> = Object.freeze({
  sizeWarnBytes: 10 * 1024 * 1024,
  sizeErrorBytes: 50 * 1024 * 1024,
  sizeSuggestContinueAsNewBytes: 4 * 1024 * 1024,
  countWarn: 10 * 1024,
  countError: 50 * 1024,
  countSuggestContinueAsNew: 4 * 1024,
});

export function workflowHistoryLimitExceeded(
  historySizeBytes: number,
  historyCount: number,
  limits: WorkflowHistoryLimits,
): WorkflowHistoryLimitKind | undefined {
  if (historySizeBytes > limits.sizeErrorBytes) return 'size';
  if (historyCount > limits.countError) return 'count';
  return undefined;
}

const historyLimitWarningSuppressionMs = 60_000;
const historyLimitWarningTimes = new Map<string, number>();

export function logWorkflowHistoryLimitWarning(
  kind: WorkflowHistoryLimitKind,
  namespaceName: string,
  workflowId: string,
  runId: string,
  historySizeBytes: number,
  historyCount: number,
  threshold: number,
  exceededErrorLimit = false,
): void {
  const warningKey = namespaceName + '\u0000' + workflowId + '\u0000' + runId + '\u0000' + kind +
    (exceededErrorLimit ? '\u0000error' : '\u0000warn');
  const now = monotonicNow();
  const lastLoggedAt = historyLimitWarningTimes.get(warningKey);
  if (lastLoggedAt !== undefined && now - lastLoggedAt < historyLimitWarningSuppressionMs) return;
  historyLimitWarningTimes.delete(warningKey);
  historyLimitWarningTimes.set(warningKey, now);
  if (historyLimitWarningTimes.size > 20_000) {
    for (const [key, loggedAt] of historyLimitWarningTimes) {
      if (now - loggedAt >= historyLimitWarningSuppressionMs) historyLimitWarningTimes.delete(key);
    }
    while (historyLimitWarningTimes.size > 20_000) {
      const [oldestKey] = historyLimitWarningTimes.keys();
      if (oldestKey === undefined) break;
      historyLimitWarningTimes.delete(oldestKey);
    }
  }

  console.warn(
    exceededErrorLimit
      ? 'Workflow history ' + kind + ' exceeds its configured error threshold; terminating execution'
      : 'Workflow history ' + kind + ' exceeds its configured warning threshold',
    {
      namespace: namespaceName,
      workflowId,
      runId,
      historySizeBytes,
      historyCount,
      threshold,
    },
  );
}
