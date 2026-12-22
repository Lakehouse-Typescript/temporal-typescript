import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { LeasedTask } from '../src/domain.js';
import { evaluateFifoCandidatePage, evaluateFifoMatchingCandidates, fifoInitialCandidatePageSize } from '../src/matching/matching-candidate-evaluation.js';
import type { MatchingTaskCandidatePage } from '../src/matching/matching-task-store.js';

function page(times: number[], partitions = times.map(() => 0)): MatchingTaskCandidatePage {
  const candidates: LeasedTask[] = times.map((_, index) => ({
    id: String(index), partitionId: partitions[index]!, namespaceId: 'ns', workflowId: 'wf', runId: 'run',
    kind: 'workflow', taskQueue: 'queue', scheduledEventId: 2, taskToken: '', leaseOwner: '', leaseUntil: 0, attempt: 1,
  }));
  return { candidates, cursors: candidates.map((candidate, index) => ({
    taskId: candidate.id, priorityKey: 1, fairnessKey: '', createdAt: times[index]!,
  })) };
}

function evaluator(eligible: (id: string) => boolean, fairnessEnabled = false) {
  const batches: string[][] = [];
  return {
    batches,
    evaluate: async (tasks: LeasedTask[]) => {
      batches.push(tasks.map(task => task.id));
      return { decisions: new Map(tasks.map(task => [task.id, { eligible: eligible(task.id) }])),
        queueConfig: { fairnessEnabled, requiresEagerCandidateEvaluation: false } };
    },
  };
}

function numberedPage(times: number[], start = 0): MatchingTaskCandidatePage {
  const result = page(times);
  result.candidates.forEach((candidate, index) => {
    candidate.id = String(start + index);
    result.cursors![index]!.taskId = candidate.id;
  });
  const last = result.cursors?.at(-1);
  if (last) result.nextCursor = last;
  return result;
}

test('a small FIFO read selects an early task without reading the rest', async () => {
  const initial = numberedPage(Array.from({ length: fifoInitialCandidatePageSize }, (_, index) => index));
  const { evaluate, batches } = evaluator(() => true);
  const result = await evaluateFifoCandidatePage(initial, async () => { throw new Error('Unexpected read'); }, evaluate, 512);
  assert.equal(result.candidates[0]?.id, '0');
  assert.deepEqual(batches, [['0']]);
});

test('a small FIFO read extends past ineligible tasks and advances its cursor', async () => {
  const initial = numberedPage(Array.from({ length: 16 }, (_, index) => index));
  const remainder = numberedPage([16, 17, 18, 19, 20], 16);
  const { evaluate } = evaluator(id => id === '19');
  const result = await evaluateFifoCandidatePage(initial, async (cursor, limit) => {
    assert.equal(cursor.taskId, '15');
    assert.equal(limit, 496);
    return remainder;
  }, evaluate, 512);
  assert.equal(result.decisions.get('19')?.eligible, true);
  assert.equal(result.nextCursor?.taskId, '20');
});

test('a small FIFO read evaluates all remaining tasks for eager History checks', async () => {
  const initial = numberedPage(Array.from({ length: 16 }, (_, index) => index));
  const remainder = numberedPage([16, 17, 18], 16);
  const evaluated: string[] = [];
  const result = await evaluateFifoCandidatePage(initial, async () => remainder, async tasks => {
    evaluated.push(...tasks.map(task => task.id));
    return { decisions: new Map(tasks.map(task => [task.id, { eligible: true }])), queueConfig: {} };
  }, 512);
  assert.equal(result.candidates.length, 19);
  assert.equal(new Set(evaluated).size, 19);
  assert.equal(evaluated.length, 19);
});

test('a small FIFO read includes the complete timestamp tie across its boundary', async () => {
  const initial = numberedPage(Array(16).fill(10));
  const remainder = numberedPage([10, 10, 11], 16);
  const { evaluate, batches } = evaluator(() => true);
  const result = await evaluateFifoCandidatePage(initial, async () => remainder, evaluate, 512);
  assert.equal(result.candidates.length, 18);
  assert.deepEqual(batches.map(batch => batch.length), [16, 2]);
  assert.equal(result.decisions.has('18'), false);
});

test('small FIFO reads select the same task as a full page across timestamp boundaries', async () => {
  let seed = 83;
  const random = (limit: number) => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed % limit;
  };
  for (let trial = 0; trial < 200; trial++) {
    const times = Array.from({ length: 60 }, () => random(30)).sort((a, b) => a - b);
    const eligible = new Set(times.flatMap((_, index) => random(8) === 0 ? [String(index)] : []));
    const initial = numberedPage(times.slice(0, 16));
    const { evaluate } = evaluator(id => eligible.has(id));
    const result = await evaluateFifoCandidatePage(initial, async () => numberedPage(times.slice(16), 16), evaluate, 512);
    const select = (ids: Set<string>) => times.map((time, index) => ({ time, id: String(index) }))
      .filter(row => ids.has(row.id)).sort((a, b) => a.time - b.time || (a.id < b.id ? -1 : 1))[0]?.id;
    const selected = new Set([...result.decisions].filter(([, decision]) => decision.eligible).map(([id]) => id));
    assert.equal(select(selected), select(eligible), String(trial));
  }
});

test('FIFO stops after the first eligible creation-time group', async () => {
  const candidates = page([10, 10, 11, 12]);
  candidates.candidates[0]!.id = 'z';
  candidates.cursors![0]!.taskId = 'z';
  const { evaluate, batches } = evaluator(() => true);
  const result = await evaluateFifoMatchingCandidates(candidates, evaluate);
  assert.deepEqual(batches, [['z', '1']]);
  assert.deepEqual(result.candidates.map(task => task.id), ['z', '1']);
  assert.deepEqual([...result.decisions.keys()], ['z', '1']);
});

test('FIFO continues past ineligible candidates and evaluates all when none qualify', async () => {
  const candidates = page(Array.from({ length: 40 }, (_, index) => index));
  const first = evaluator(id => id === '3');
  const result = await evaluateFifoMatchingCandidates(candidates, first.evaluate);
  assert.equal(result.decisions.get('3')?.eligible, true);
  assert.equal(first.batches.length, 2);
  assert.ok(result.candidates.length < candidates.candidates.length);

  const none = evaluator(() => false);
  const empty = await evaluateFifoMatchingCandidates(candidates, none.evaluate);
  assert.equal(empty.candidates.length, 40);
  assert.equal(empty.decisions.size, 40);
});

test('FIFO evaluates the whole page when partitions or cursor metadata differ', async () => {
  for (const candidates of [page([1, 2], [0, 1]), { candidates: page([1, 2]).candidates },
    { ...page([1, 2]), cursors: [] }]) {
    const { evaluate, batches } = evaluator(() => true);
    const result = await evaluateFifoMatchingCandidates(candidates, evaluate);
    assert.deepEqual(batches, [['0', '1']]);
    assert.equal(result.candidates.length, 2);
  }
});

test('a change to fairness configuration is returned for a new scan', async () => {
  const { evaluate, batches } = evaluator(() => true, true);
  const result = await evaluateFifoMatchingCandidates(page([1, 2]), evaluate);
  assert.deepEqual(batches, [['0']]);
  assert.equal(result.queueConfig.fairnessEnabled, true);
});

test('FIFO evaluates the rest when History requires side effects for every candidate', async () => {
  const batches: string[][] = [];
  const result = await evaluateFifoMatchingCandidates(page([1, 2, 3]), async tasks => {
    batches.push(tasks.map(task => task.id));
    return {
      decisions: new Map(tasks.map(task => [task.id, { eligible: true }])),
      queueConfig: { requiresEagerCandidateEvaluation: true },
    };
  });
  assert.deepEqual(batches, [['0'], ['1', '2']]);
  assert.equal(result.decisions.size, 3);
});

test('FIFO evaluates the rest when History does not report evaluation requirements', async () => {
  const batches: string[][] = [];
  const result = await evaluateFifoMatchingCandidates(page([1, 2, 3]), async tasks => {
    batches.push(tasks.map(task => task.id));
    return { decisions: new Map(tasks.map(task => [task.id, { eligible: true }])), queueConfig: {} };
  });
  assert.deepEqual(batches, [['0'], ['1', '2']]);
  assert.equal(result.decisions.size, 3);
});

test('FIFO retains every candidate tied with the last evaluated time', async () => {
  const { evaluate, batches } = evaluator(id => id === '2');
  const result = await evaluateFifoMatchingCandidates(page([1, 2, 3, 3, 4]), evaluate);
  assert.deepEqual(batches, [['0'], ['1', '2', '3', '4']]);
  assert.equal(result.decisions.get('2')?.eligible, true);
});

test('FIFO selects the same task as evaluating the entire page', async () => {
  let random = 19;
  const next = (limit: number) => {
    random = (random * 1664525 + 1013904223) >>> 0;
    return random % limit;
  };
  for (let trial = 0; trial < 200; trial++) {
    const rows = Array.from({ length: 40 }, (_, index) => ({
      id: String(index), priority: next(5), time: next(12), eligible: next(7) === 0,
    })).sort((left, right) => left.priority - right.priority || left.time - right.time ||
      (left.id < right.id ? 1 : -1));
    const candidates = page(rows.map(row => row.time));
    rows.forEach((row, index) => {
      candidates.candidates[index]!.id = row.id;
      candidates.cursors![index]!.taskId = row.id;
      candidates.cursors![index]!.priorityKey = row.priority;
    });
    const eligible = new Set(rows.filter(row => row.eligible).map(row => row.id));
    const { evaluate } = evaluator(id => eligible.has(id));
    const result = await evaluateFifoMatchingCandidates(candidates, evaluate);
    const select = (ids: Set<string>) => rows.filter(row => ids.has(row.id))
      .sort((left, right) => left.priority - right.priority || left.time - right.time ||
        (left.id < right.id ? -1 : 1))[0]?.id;
    assert.equal(select(new Set([...result.decisions].filter(([, decision]) => decision.eligible).map(([id]) => id))),
      select(eligible), String(trial));
  }
});
