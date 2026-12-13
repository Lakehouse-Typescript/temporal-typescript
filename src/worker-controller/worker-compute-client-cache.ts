export const maximumWorkerComputeClients = 256;

export interface WorkerComputeClientLease<ClientType> {
  client: ClientType;
  release(): void;
}

interface ClientEntry<ClientType> {
  client?: ClientType;
  clientPromise: Promise<ClientType>;
  activeCalls: number;
}

/** Retains recently used worker clients while active provider calls finish before eviction. */
export class WorkerComputeClientCache<ClientType> {
  private readonly entries = new Map<string, ClientEntry<ClientType>>();
  private readonly disposals = new Set<Promise<void>>();
  private closed = false;
  private closePromise?: Promise<void>;

  constructor(
    private readonly closeClient: (client: ClientType) => void | Promise<void>,
    private readonly maximumEntries = maximumWorkerComputeClients,
  ) {
    if (!Number.isSafeInteger(maximumEntries) || maximumEntries < 1) {
      throw new Error('Worker compute client cache size must be a positive integer');
    }
  }

  async acquire(key: string, create: () => ClientType | Promise<ClientType>): Promise<WorkerComputeClientLease<ClientType>> {
    if (this.closed) throw new Error('Worker compute client cache is closed');
    let entry = this.entries.get(key);
    if (entry) {
      this.entries.delete(key);
      this.entries.set(key, entry);
      entry.activeCalls++;
    } else {
      this.trim(this.maximumEntries - 1);
      const entryRef: { current?: ClientEntry<ClientType> } = {};
      const clientPromise = Promise.resolve().then(create).then(client => {
        const createdEntry = entryRef.current;
        if (!createdEntry) {
          this.dispose(client);
          throw new Error('Worker compute client cache could not register a client');
        }
        createdEntry.client = client;
        if (this.closed || this.entries.get(key) !== createdEntry) {
          this.dispose(client);
          throw new Error('Worker compute client cache is closed');
        }
        return client;
      }).catch(error => {
        const createdEntry = entryRef.current;
        if (createdEntry && this.entries.get(key) === createdEntry) this.entries.delete(key);
        throw error;
      });
      entry = { clientPromise, activeCalls: 1 };
      entryRef.current = entry;
      this.entries.set(key, entry);
    }

    const leasedEntry = entry;
    let released = false;
    const release = (): void => {
      if (released) return;
      released = true;
      leasedEntry.activeCalls = Math.max(0, leasedEntry.activeCalls - 1);
      if (this.entries.get(key) === leasedEntry) {
        this.entries.delete(key);
        this.entries.set(key, leasedEntry);
      }
      this.trim(this.maximumEntries);
    };

    try {
      const client = await leasedEntry.clientPromise;
      if (this.closed) {
        release();
        throw new Error('Worker compute client cache is closed');
      }
      return { client, release };
    } catch (error) {
      release();
      throw error;
    }
  }

  close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closed = true;
    const entries = [...this.entries.values()];
    this.entries.clear();
    for (const entry of entries) {
      if (entry.client !== undefined) this.dispose(entry.client);
    }
    this.closePromise = Promise.allSettled(entries.map(entry => entry.clientPromise))
      .then(() => Promise.allSettled([...this.disposals]))
      .then(() => undefined);
    return this.closePromise;
  }

  private trim(maximumEntries: number): void {
    let excess = this.entries.size - maximumEntries;
    if (excess <= 0) return;
    for (const [key, entry] of this.entries) {
      if (excess <= 0) break;
      if (entry.activeCalls > 0) continue;
      this.entries.delete(key);
      if (entry.client !== undefined) this.dispose(entry.client);
      excess--;
    }
  }

  private dispose(client: ClientType): void {
    const disposal = Promise.resolve().then(() => this.closeClient(client)).then(() => undefined, () => undefined);
    this.disposals.add(disposal);
    void disposal.finally(() => this.disposals.delete(disposal));
  }
}
