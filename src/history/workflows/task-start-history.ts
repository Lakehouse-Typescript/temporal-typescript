/**
 * History reads made by task-start callbacks (eligibility checks, started-event factories and the versioning checks
 * they call), shared within one store transaction context.
 *
 * A lease runs several callbacks against the same transaction context and workflow record (for a workflow task:
 * the eligibility check, the worker-versioning lease check, the started-event factory and its versioning
 * transition), and each used to read the run's whole History through the transaction. The store appends the
 * started event only after the factory returns, so within one transaction context and one record object, with the
 * record's nextEventId unchanged, every one of those reads returns the same History; it is now read once. A bounded
 * process cache can also reuse that snapshot across leases after validating the transaction's History version.
 *
 * A read is shared only between calls that pass the identical transaction context object and the identical record
 * object; stores that create a new context per callback, or reload the record, simply read again. The copy-returning
 * helper gives every caller a fresh array; the read-only view helper shares one shallowly frozen array per read.
 */
import type { WorkflowRecord } from '../../domain.js';
import type { AsyncTaskStartTransactionContext } from '../../persistence/store.js';
import type { HistoryReadCache } from '../history-read-cache.js';

interface TransactionHistoryRead {
  readonly nextEventId: number;
  readonly history: Promise<readonly Uint8Array[]>;
  sharedView?: Promise<readonly Uint8Array[]>;
}

const reads = new WeakMap<AsyncTaskStartTransactionContext, WeakMap<WorkflowRecord, TransactionHistoryRead>>();

/** The workflow's History as `transaction.listHistory` returns it, read at most once per context and record. */
export async function taskStartTransactionHistory(
  transaction: AsyncTaskStartTransactionContext,
  workflow: WorkflowRecord,
): Promise<Uint8Array[]> {
  return (await transactionHistoryRead(transaction, workflow).history).slice();
}

/** The same shallowly frozen History array for read-only consumers within one transaction and record. */
export function taskStartTransactionHistoryView(
  transaction: AsyncTaskStartTransactionContext,
  workflow: WorkflowRecord,
  cache?: HistoryReadCache,
): Promise<readonly Uint8Array[]> {
  const read = transactionHistoryRead(transaction, workflow, cache);
  return read.sharedView ??= read.history;
}

function transactionHistoryRead(
  transaction: AsyncTaskStartTransactionContext,
  workflow: WorkflowRecord,
  cache?: HistoryReadCache,
): TransactionHistoryRead {
  let byRecord = reads.get(transaction);
  if (!byRecord) {
    byRecord = new WeakMap();
    reads.set(transaction, byRecord);
  }
  let read = byRecord.get(workflow);
  if (!read || read.nextEventId !== workflow.nextEventId) {
    const key = {
      namespaceId: workflow.namespaceId,
      workflowId: workflow.workflowId,
      runId: workflow.runId,
    };
    const pending = (async (): Promise<readonly Uint8Array[]> => {
      let lookup: Awaited<ReturnType<HistoryReadCache['taskStartHistory']>> | undefined;
      if (cache) {
        try {
          lookup = await cache.taskStartHistory(key, transaction);
        } catch {
          // A cache page read is only an optimization; use the transaction's full History read on failure.
        }
      }
      if (lookup?.history) return lookup.history;
      const history = Object.freeze((await transaction.listHistory(key)).slice());
      if (cache && lookup?.version !== undefined) {
        try {
          await cache.rememberTaskStartHistory(key, transaction, history, lookup.version);
        } catch {
          // The transaction read remains valid even when the optional cache update fails.
        }
      }
      return history;
    })();
    const created: TransactionHistoryRead = { nextEventId: workflow.nextEventId, history: pending };
    read = created;
    byRecord.set(workflow, created);
    // A failed read is not shared: the next call reads again, as it did before reads were shared.
    pending.catch(() => {
      if (byRecord.get(workflow) === created) byRecord.delete(workflow);
    });
  }
  return read;
}
