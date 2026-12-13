/**
 * Parses a replication envelope (`{"senderClusterName":...,"snapshotSequence":...,"snapshot":...}`) from the
 * decoded body chunks without joining them into one string, and returns the snapshot as raw JSON text so a large
 * snapshot is parsed only once, by the store that applies it.
 */

export interface SegmentedJsonSource {
  length: number;
  charAt(index: number): string | undefined;
  slice(start: number, end: number): string;
}

export function segmentedJsonSource(chunks: readonly string[]): SegmentedJsonSource {
  const starts: number[] = [];
  let length = 0;
  for (const chunk of chunks) {
    starts.push(length);
    length += chunk.length;
  }
  let lastSegment = 0;
  const segmentAt = (offset: number): number => {
    let low = 0;
    let high = starts.length;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      if (starts[middle]! <= offset) low = middle + 1;
      else high = middle;
    }
    return low - 1;
  };
  const source: SegmentedJsonSource = {
    length,
    charAt(index) {
      if (index < 0 || index >= length) return undefined;
      if (index < starts[lastSegment]!) lastSegment = segmentAt(index);
      while (lastSegment + 1 < starts.length && index >= starts[lastSegment + 1]!) lastSegment += 1;
      return chunks[lastSegment]?.[index - starts[lastSegment]!];
    },
    slice(start, end) {
      if (start < 0 || end > length || end < start) throw new RangeError('JSON slice is outside the source');
      if (start === end) return '';
      const firstSegment = segmentAt(start);
      const lastSegment = segmentAt(end - 1);
      if (firstSegment === lastSegment) {
        return chunks[firstSegment]!.slice(start - starts[firstSegment]!, end - starts[firstSegment]!);
      }
      const parts = [chunks[firstSegment]!.slice(start - starts[firstSegment]!)];
      for (let segment = firstSegment + 1; segment < lastSegment; segment += 1) parts.push(chunks[segment]!);
      parts.push(chunks[lastSegment]!.slice(0, end - starts[lastSegment]!));
      return parts.join('');
    },
  };
  return source;
}

function skipJsonWhitespace(source: SegmentedJsonSource, start: number): number {
  let index = start;
  while (source.charAt(index) === ' ' || source.charAt(index) === '\t' ||
    source.charAt(index) === '\n' || source.charAt(index) === '\r') index += 1;
  return index;
}

function jsonStringEnd(source: SegmentedJsonSource, start: number): number {
  if (source.charAt(start) !== '"') throw new TypeError('Replication envelope contains an invalid JSON string');
  for (let index = start + 1; index < source.length; index += 1) {
    const character = source.charAt(index)!;
    if (character === '"') return index + 1;
    if (character.charCodeAt(0) < 0x20) throw new TypeError('Replication envelope contains an invalid JSON string');
    if (character !== '\\') continue;
    index += 1;
    const escape = source.charAt(index);
    if (escape === 'u') {
      const digits = source.slice(index + 1, index + 5);
      if (!/^[\da-f]{4}$/i.test(digits)) {
        throw new TypeError('Replication envelope contains an invalid JSON string');
      }
      index += 4;
    } else if (escape === undefined || !'"\\/bfnrt'.includes(escape)) {
      throw new TypeError('Replication envelope contains an invalid JSON string');
    }
  }
  throw new TypeError('Replication envelope contains an unterminated JSON string');
}

function jsonValueEnd(source: SegmentedJsonSource, start: number): number {
  const first = source.charAt(start);
  if (first === '"') return jsonStringEnd(source, start);
  if (first !== '{' && first !== '[') {
    let index = start;
    while (index < source.length && !/[\s,}\]]/.test(source.charAt(index)!)) index += 1;
    if (index === start) throw new TypeError('Replication envelope contains an invalid JSON value');
    return index;
  }

  const rootCloser = first === '{' ? '}' : ']';
  let depth = 1;
  for (let index = start + 1; index < source.length; index += 1) {
    const character = source.charAt(index)!;
    if (character === '"') {
      index = jsonStringEnd(source, index) - 1;
    } else if (character === '{' || character === '[') {
      depth += 1;
    } else if (character === '}' || character === ']') {
      depth -= 1;
      if (depth === 0) {
        if (character !== rootCloser) throw new TypeError('Replication envelope contains mismatched JSON delimiters');
        return index + 1;
      }
    }
  }
  throw new TypeError('Replication envelope contains an unterminated JSON value');
}

export function parseReplicationEnvelope(source: SegmentedJsonSource): {
  senderClusterName: unknown;
  snapshotSequence: unknown;
  snapshotJson?: string;
} {
  const fields = new Map<string, { start: number; end: number }>();
  let index = skipJsonWhitespace(source, 0);
  if (source.charAt(index) !== '{') throw new TypeError('Replication envelope must be a JSON object');
  index = skipJsonWhitespace(source, index + 1);
  if (source.charAt(index) === '}') {
    index += 1;
  } else {
    for (;;) {
      const keyEnd = jsonStringEnd(source, index);
      const key = JSON.parse(source.slice(index, keyEnd)) as unknown;
      if (typeof key !== 'string') throw new TypeError('Replication envelope contains an invalid property');
      index = skipJsonWhitespace(source, keyEnd);
      if (source.charAt(index) !== ':') throw new TypeError('Replication envelope contains an invalid property');
      const valueStart = skipJsonWhitespace(source, index + 1);
      const valueEnd = jsonValueEnd(source, valueStart);
      if (key === 'senderClusterName' || key === 'snapshotSequence' || key === 'snapshot') {
        const previous = fields.get(key);
        if (previous) JSON.parse(source.slice(previous.start, previous.end));
        fields.set(key, { start: valueStart, end: valueEnd });
      } else {
        JSON.parse(source.slice(valueStart, valueEnd));
      }
      index = skipJsonWhitespace(source, valueEnd);
      if (source.charAt(index) === ',') {
        index = skipJsonWhitespace(source, index + 1);
        if (source.charAt(index) === '}') throw new TypeError('Replication envelope contains a trailing comma');
        continue;
      }
      if (source.charAt(index) === '}') {
        index += 1;
        break;
      }
      throw new TypeError('Replication envelope contains an invalid property separator');
    }
  }
  if (skipJsonWhitespace(source, index) !== source.length) {
    throw new TypeError('Replication envelope contains trailing data');
  }

  const senderClusterName = fields.has('senderClusterName')
    ? JSON.parse(source.slice(fields.get('senderClusterName')!.start, fields.get('senderClusterName')!.end)) as unknown
    : undefined;
  const snapshotSequence = fields.has('snapshotSequence')
    ? JSON.parse(source.slice(fields.get('snapshotSequence')!.start, fields.get('snapshotSequence')!.end)) as unknown
    : undefined;
  const snapshotRange = fields.get('snapshot');
  const snapshotJson = snapshotRange ? source.slice(snapshotRange.start, snapshotRange.end) : undefined;
  return { senderClusterName, snapshotSequence, ...(snapshotJson === undefined ? {} : { snapshotJson }) };
}
