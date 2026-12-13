export async function forEachConcurrent<T>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<void>,
): Promise<void> {
  await forEachConcurrentCount(values.length, concurrency, index => operation(values[index]!));
}

export async function forEachConcurrentCount(
  count: number,
  concurrency: number,
  operation: (index: number) => Promise<void>,
): Promise<void> {
  if (!Number.isSafeInteger(count) || count < 0 || !Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new RangeError('Iteration count must be non-negative and concurrency must be a positive safe integer');
  }

  let cursor = 0;
  let failed = false;
  let failure: unknown;
  const worker = async (): Promise<void> => {
    while (!failed) {
      const index = cursor++;
      if (index >= count) return;
      try {
        await operation(index);
      } catch (error) {
        if (!failed) failure = error;
        failed = true;
      }
    }
  };

  await Promise.all(Array.from({ length: Math.min(count, concurrency) }, () => worker()));
  if (failed) throw failure;
}
