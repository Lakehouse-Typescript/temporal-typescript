/**
 * JSON numbers that a JavaScript number would change.
 *
 * Payload shorthand passes JSON through the server: a payload in a REST request is stored as JSON text, and stored
 * JSON is returned in the response. `JSON.parse` alone would turn 9007199254740993 into 9007199254740992 and 1.0 into
 * 1 on the way. `parseJsonKeepingNumbers` keeps such a number as a `JSON.rawJSON` object holding its source text,
 * which `JSON.stringify` writes back unchanged.
 */

interface RawJsonNumber {
  readonly rawJSON: string;
}

/** The parts of `JSON` that TypeScript's library does not declare yet; Node.js has had them since version 21. */
const json = JSON as unknown as {
  parse(text: string, reviver: (key: string, value: unknown, context: { source?: string }) => unknown): unknown;
  rawJSON(text: string): RawJsonNumber;
  isRawJSON(value: unknown): value is RawJsonNumber;
};

export function isRawJsonNumber(value: unknown): value is RawJsonNumber {
  return json.isRawJSON(value);
}

/**
 * Text that may hold a number JavaScript would write differently: an exponent, more than 15 digits, a fraction ending
 * in 0 or below 0.000001, or -0. Any other number is written back as it was read, and most JSON has no such number.
 */
const inexactNumberHint = /\d[eE]|[\d.]{16}|\.\d*0(?!\d)|0\.0{6}|-0(?![\d.])/;

/**
 * Parses JSON, keeping each number that would not be written back as it was read. `inspect` sees the plain parsed
 * value first; it can reject nesting too deep for the second, recursive pass.
 */
export function parseJsonKeepingNumbers(text: string, inspect?: (value: unknown) => void): unknown {
  const parsed = JSON.parse(text) as unknown;
  if (!inexactNumberHint.test(text)) return parsed;
  inspect?.(parsed);
  return json.parse(text, (_key, value, { source }) =>
    typeof value === 'number' && source !== undefined && JSON.stringify(value) !== source ? json.rawJSON(source) : value);
}

/** Turns a number kept by `parseJsonKeepingNumbers` into an ordinary one; any other value is returned as it is. */
export function plainJsonNumber(value: unknown): unknown {
  return isRawJsonNumber(value) ? Number(value.rawJSON) : value;
}
