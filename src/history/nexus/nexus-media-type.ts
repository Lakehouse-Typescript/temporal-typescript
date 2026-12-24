const mimeToken = /^[!#$%&'*+.^_`{|}~0-9A-Za-z-]+/;
const mimeSpecials = '()<>@,;:\\"/[]?=';
/** Unicode white space, as Go's mime package trims it: header values hold UTF-8 bytes as Latin-1 characters. */
const mimeSpace = '(?:[\\t-\\r ]|\\xc2[\\x85\\xa0]|\\xe1\\x9a\\x80|\\xe2\\x80[\\x80-\\x8a\\xa8\\xa9\\xaf]|\\xe2\\x81\\x9f|\\xe3\\x80\\x80)';
const leadingSpace = new RegExp(`^${mimeSpace}+`);
const trailingSpace = new RegExp(`${mimeSpace}$`);

function trimStart(value: string): string {
  return value.replace(leadingSpace, '');
}

function trimEnd(value: string): string {
  let end = value.length;
  // One character at a time: a repeated pattern anchored at the end rescans every run of spaces.
  for (let space; (space = trailingSpace.exec(value.slice(Math.max(0, end - 3), end))); end -= space[0].length);
  return value.slice(0, end);
}

function decodePercentBytes(value: string): Buffer | undefined {
  if (/%(?![0-9a-f]{2})/i.test(value)) return undefined;
  const parts: Buffer[] = [];
  let offset = 0;
  for (const match of value.matchAll(/%([0-9a-f]{2})/gi)) {
    const index = match.index;
    parts.push(Buffer.from(value.slice(offset, index), 'latin1'), Buffer.from([Number.parseInt(match[1]!, 16)]));
    offset = index + 3;
  }
  parts.push(Buffer.from(value.slice(offset), 'latin1'));
  return Buffer.concat(parts);
}

function decodeExtendedValue(value: string): Buffer | undefined {
  const match = /^(us-ascii|utf-8)'[^']*'(.*)$/is.exec(value);
  return match ? decodePercentBytes(match[2]!) : undefined;
}

/** Parse the MIME parameters used by Nexus, including RFC 2231 continuations. */
export function parseNexusMediaType(value: string): { essence: string; parameters: Map<string, Buffer> } | undefined {
  const separator = value.indexOf(';');
  const essence = trimEnd(trimStart(separator < 0 ? value : value.slice(0, separator))).toLowerCase();
  // Go accepts a type without a subtype.
  if (!/^[!#$%&'*+.^_`{|}~0-9a-z-]+(?:\/[!#$%&'*+.^_`{|}~0-9a-z-]+)?$/.test(essence)) return undefined;
  const raw = new Map<string, string>();
  let rest = separator < 0 ? '' : value.slice(separator);
  while (rest.length) {
    rest = trimStart(rest);
    if (!rest) break;
    if (!rest.startsWith(';')) return undefined;
    rest = trimStart(rest.slice(1));
    if (!rest) break;
    const key = mimeToken.exec(rest)?.[0]?.toLowerCase();
    if (!key) return undefined;
    rest = trimStart(rest.slice(key.length));
    if (!rest.startsWith('=')) return undefined;
    rest = trimStart(rest.slice(1));
    let parameter: string;
    if (rest.startsWith('"')) {
      parameter = '';
      let index = 1;
      for (; index < rest.length && rest[index] !== '"'; index++) {
        const character = rest[index]!;
        if (character === '\r' || character === '\n') return undefined;
        if (character === '\\' && index + 1 < rest.length && mimeSpecials.includes(rest[index + 1]!)) {
          parameter += rest[++index];
        } else {
          parameter += character;
        }
      }
      if (index === rest.length) return undefined;
      rest = rest.slice(index + 1);
    } else {
      const token = mimeToken.exec(rest)?.[0];
      if (!token) return undefined;
      parameter = token;
      rest = rest.slice(token.length);
    }
    if (raw.has(key) && raw.get(key) !== parameter) return undefined;
    raw.set(key, parameter);
  }

  const parameters = new Map<string, Buffer>();
  const continuations = new Map<string, Map<string, string>>();
  for (const [key, parameter] of raw) {
    const star = key.indexOf('*');
    if (star < 0) {
      parameters.set(key, Buffer.from(parameter, 'latin1'));
    } else {
      const base = key.slice(0, star);
      const pieces = continuations.get(base) ?? new Map<string, string>();
      pieces.set(key, parameter);
      continuations.set(base, pieces);
    }
  }
  for (const [base, pieces] of continuations) {
    const single = pieces.get(`${base}*`);
    if (single !== undefined) {
      const decoded = decodeExtendedValue(single);
      if (decoded) parameters.set(base, decoded);
      continue;
    }
    const parts: Buffer[] = [];
    for (let index = 0; ; index++) {
      const plain = pieces.get(`${base}*${index}`);
      if (plain !== undefined) {
        parts.push(Buffer.from(plain, 'latin1'));
        continue;
      }
      const encoded = pieces.get(`${base}*${index}*`);
      if (encoded === undefined) break;
      parts.push((index === 0 ? decodeExtendedValue(encoded) : decodePercentBytes(encoded)) ?? Buffer.alloc(0));
    }
    if (parts.length) parameters.set(base, Buffer.concat(parts));
  }
  return { essence, parameters };
}
