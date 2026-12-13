const minimumCassandraInt64 = -(1n << 63n);
const maximumCassandraInt64 = (1n << 63n) - 1n;

export function cassandraInt64(value: unknown, field: string): bigint {
  let parsed: bigint | undefined;
  if (typeof value === 'bigint') parsed = value;
  else if (typeof value === 'number' && Number.isSafeInteger(value)) parsed = BigInt(value);
  else if (typeof value === 'string' && /^-?\d+$/.test(value)) parsed = BigInt(value);
  else if (value && typeof value === 'object' && 'toString' in value) {
    const text = String(value);
    if (/^-?\d+$/.test(text)) parsed = BigInt(text);
  }
  if (parsed === undefined || parsed < minimumCassandraInt64 || parsed > maximumCassandraInt64) {
    throw new TypeError(`Cassandra ${field} must be a valid signed int64`);
  }
  return parsed;
}
