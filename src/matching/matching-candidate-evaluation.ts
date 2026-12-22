import type { LeasedTask } from '../domain.js';
import type { MatchingTaskEligibilityDecision } from '../history/history-client.js';
import type { MatchingQueueConfig, MatchingTaskCandidateCursor, MatchingTaskCandidatePage } from './matching-task-store.js';

interface CandidateEvaluation {
  decisions: Map<string, MatchingTaskEligibilityDecision>;
  queueConfig: MatchingQueueConfig;
}

export const fifoInitialCandidatePageSize = 16;

/** Extends a small, single-partition read when selection needs the rest of the page. */
export async function evaluateFifoCandidatePage(
  page: MatchingTaskCandidatePage,
  readMore: (after: MatchingTaskCandidateCursor, limit: number) => Promise<MatchingTaskCandidatePage>,
  evaluate: (candidates: LeasedTask[]) => Promise<CandidateEvaluation>,
  pageSize: number,
): Promise<CandidateEvaluation & { candidates: LeasedTask[]; nextCursor?: MatchingTaskCandidateCursor }> {
  let needsFullPage = false;
  const trackedEvaluate = async (candidates: LeasedTask[]) => {
    const result = await evaluate(candidates);
    needsFullPage ||= result.queueConfig.requiresEagerCandidateEvaluation !== false;
    return result;
  };
  const first = await evaluateFifoMatchingCandidates(page, trackedEvaluate);
  const result = { ...first, ...(page.nextCursor ? { nextCursor: page.nextCursor } : {}) };
  if (first.queueConfig.fairnessEnabled === true || page.candidates.length < fifoInitialCandidatePageSize ||
    page.candidates.length >= pageSize || !page.nextCursor || !page.cursors?.length) return result;

  const eligible = first.candidates.find(candidate => first.decisions.get(candidate.id)?.eligible);
  const eligibleCursor = eligible && page.cursors.find(cursor => cursor.taskId === eligible.id);
  const lastCursor = page.cursors.at(-1)!;
  const tieAtBoundary = eligibleCursor?.priorityKey === lastCursor.priorityKey &&
    eligibleCursor.createdAt === lastCursor.createdAt;
  if (!needsFullPage && eligible && !tieAtBoundary) return result;

  const remainder = await readMore(page.nextCursor, pageSize - page.candidates.length);
  if (remainder.nextCursor) result.nextCursor = remainder.nextCursor;
  else if (remainder.candidates.length) delete result.nextCursor;
  let additional: CandidateEvaluation & { candidates: LeasedTask[] };
  const mixedNamespaces = remainder.candidates.some(candidate => candidate.namespaceId !== page.candidates[0]?.namespaceId);
  if (needsFullPage || mixedNamespaces) {
    additional = remainder.candidates.length ? { candidates: remainder.candidates, ...await evaluate(remainder.candidates) }
      : { candidates: [], decisions: new Map(), queueConfig: first.queueConfig };
  } else if (!eligible) {
    additional = await evaluateFifoMatchingCandidates(remainder, evaluate);
  } else {
    // The selected timestamp may continue on the next page. Only its tied tasks affect selection.
    const cursors = remainder.cursors;
    let count = 0;
    while (count < (cursors?.length ?? 0) && cursors![count]!.priorityKey === lastCursor.priorityKey &&
      cursors![count]!.createdAt === lastCursor.createdAt) count++;
    const tied = cursors?.length === remainder.candidates.length
      ? remainder.candidates.slice(0, count) : remainder.candidates;
    additional = tied.length ? { candidates: tied, ...await evaluate(tied) }
      : { candidates: [], decisions: new Map(), queueConfig: first.queueConfig };
  }
  for (const [id, decision] of additional.decisions) result.decisions.set(id, decision);
  return { ...result, candidates: [...first.candidates, ...additional.candidates], queueConfig: additional.queueConfig };
}

/** Evaluates enough FIFO candidates to select a task in one partition. */
export async function evaluateFifoMatchingCandidates(
  page: MatchingTaskCandidatePage,
  evaluate: (candidates: LeasedTask[]) => Promise<CandidateEvaluation>,
): Promise<CandidateEvaluation & { candidates: LeasedTask[] }> {
  const { candidates, cursors } = page;
  const partition = candidates[0]?.partitionId;
  if (partition === undefined || !cursors || cursors.length !== candidates.length ||
    candidates.some((candidate, index) => candidate.partitionId !== partition || cursors[index]?.taskId !== candidate.id)) {
    return { candidates, ...await evaluate(candidates) };
  }

  const decisions = new Map<string, MatchingTaskEligibilityDecision>();
  let offset = 0;
  let size = 1;
  let evaluateAll = false;
  let queueConfig: MatchingQueueConfig = {};
  while (offset < candidates.length) {
    let end = Math.min(candidates.length, offset + size);
    // Stores break equal creation-time ties by task ID. Include the whole group before leasing.
    while (end < candidates.length && cursors[end - 1]!.priorityKey === cursors[end]!.priorityKey &&
      cursors[end - 1]!.createdAt === cursors[end]!.createdAt) end++;
    const result = await evaluate(candidates.slice(offset, end));
    queueConfig = result.queueConfig;
    // The caller will restart the scan with fairness ordering if the configuration changed.
    if (queueConfig.fairnessEnabled === true) return { candidates: candidates.slice(0, end), ...result };
    // Older History services do not report whether every candidate needs inspection.
    evaluateAll ||= queueConfig.requiresEagerCandidateEvaluation !== false;
    let eligible = false;
    for (const [id, decision] of result.decisions) {
      decisions.set(id, decision);
      if (decision.eligible) eligible = true;
    }
    offset = end;
    if (eligible && !evaluateAll) break;
    size = evaluateAll ? candidates.length : Math.min(512, size * 16);
  }
  return { candidates: candidates.slice(0, offset), decisions, queueConfig };
}
