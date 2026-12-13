import type { ChasmComponentRef } from '../domain.js';

export function serializeChasmComponentRef(reference: ChasmComponentRef): Uint8Array {
  validate(reference);
  return new TextEncoder().encode(JSON.stringify({ v: 1, ...reference }));
}

export function deserializeChasmComponentRef(serialized: Uint8Array | string): ChasmComponentRef {
  let value: unknown;
  try {
    value = JSON.parse(typeof serialized === 'string' ? serialized : new TextDecoder().decode(serialized)) as unknown;
  } catch {
    throw new Error('CHASM component reference is not valid JSON');
  }
  if (!value || typeof value !== 'object' || (value as { v?: unknown }).v !== 1) {
    throw new Error('CHASM component reference version is unsupported');
  }
  const { v: _version, ...reference } = value as Record<string, unknown>;
  validate(reference as unknown as ChasmComponentRef);
  return reference as unknown as ChasmComponentRef;
}

function validate(reference: ChasmComponentRef): void {
  const key = reference?.key;
  if (!key || !key.namespaceId || !key.businessId || !key.runId ||
    !Number.isSafeInteger(key.archetypeId) || key.archetypeId <= 0 || key.archetypeId > 0xffff_ffff ||
    !Array.isArray(reference.path) || reference.path.length > 100 || reference.path.some(segment => !segment) ||
    !Number.isSafeInteger(reference.initialTransitionCount) || reference.initialTransitionCount < 1 ||
    !Number.isSafeInteger(reference.lastUpdateTransitionCount) ||
    reference.lastUpdateTransitionCount < reference.initialTransitionCount) {
    throw new Error('CHASM component reference identity, path, or version is invalid');
  }
}
