import { status } from '@grpc/grpc-js';
import { RpcError } from './transport/grpc.js';
import { SearchAttributeTypeLimitExceededError } from './domain.js';
import type { NativeAsyncEventStore } from './persistence/store.js';
import { searchAttributeTypesWithAliases } from './search-attribute-aliases.js';
import {
  assertSearchAttributeTypeLimits,
  isSearchAttributeType,
  isSystemSearchAttribute,
  isValidCustomSearchAttributeName,
  searchAttributeTypeLimits,
  searchAttributeTypeNames,
} from './search-attributes.js';

type SearchAttributeStore = Pick<NativeAsyncEventStore,
  'getNamespaceByName' | 'listCustomSearchAttributes' | 'addCustomSearchAttributes' | 'removeCustomSearchAttributes' |
  'customSearchAttributesAreClusterScoped' | 'listNamespaces' | 'updateNamespace'>;

function required(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is required`);
  }
  return value.trim();
}

async function namespaceId(store: SearchAttributeStore, value: unknown): Promise<{
  name: string;
  id: string;
  customSearchAttributeAliases?: Record<string, string>;
}> {
  const name = required(value, 'namespace');
  const namespace = await store.getNamespaceByName(name);
  if (!namespace) throw new RpcError(status.NOT_FOUND, `Namespace ${name} was not found`);
  return {
    name,
    id: namespace.id,
    ...(namespace.customSearchAttributeAliases === undefined
      ? {} : { customSearchAttributeAliases: namespace.customSearchAttributeAliases }),
  };
}

export async function getCustomSearchAttributes(
  store: SearchAttributeStore,
  namespaceName: unknown,
): Promise<Record<string, number>> {
  const namespace = await namespaceId(store, namespaceName);
  return searchAttributeTypesWithAliases(
    await store.listCustomSearchAttributes(namespace.id), namespace.customSearchAttributeAliases,
  );
}

/**
 * Adds custom search attributes to a namespace the way Temporal's SQL visibility does
 * (`OperatorHandler.addSearchAttributeAliases`): a name that is already registered is skipped, so
 * the call is idempotent, and running out of pre-allocated fields of a type is INVALID_ARGUMENT.
 */
export async function addNamespaceSearchAttributes(
  store: SearchAttributeStore,
  namespaceName: unknown,
  suppliedAttributes: unknown,
): Promise<void> {
  const namespace = await namespaceId(store, namespaceName);
  if (!suppliedAttributes || typeof suppliedAttributes !== 'object' || Array.isArray(suppliedAttributes)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'searchAttributes must contain at least one attribute');
  }
  const entries = Object.entries(suppliedAttributes as Record<string, unknown>);
  if (!entries.length) throw new RpcError(status.INVALID_ARGUMENT, 'searchAttributes must contain at least one attribute');
  const requested: Array<[string, number]> = [];
  for (const [name, rawType] of entries) {
    if (!isValidCustomSearchAttributeName(name)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid search attribute name ${name}`);
    }
    if (isSystemSearchAttribute(name)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Search attribute ${name} is reserved by system.`);
    }
    const type = Number(rawType);
    if (!Number.isInteger(type) || !isSearchAttributeType(type)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Search attribute ${name} has unsupported indexed value type ${String(rawType)}`);
    }
    requested.push([name, type]);
  }
  const existing = await store.listCustomSearchAttributes(namespace.id);
  const mappedAliases = new Set(Object.values(namespace.customSearchAttributeAliases ?? {}));
  const counts = new Map<number, number>();
  for (const type of Object.values(existing)) counts.set(type, (counts.get(type) ?? 0) + 1);
  const additions: Record<string, number> = {};
  const limitError = (type: number, limit: number): RpcError => new RpcError(status.INVALID_ARGUMENT,
    `Unable to create search attributes: cannot have more than ${limit} ` +
    `search attribute of type ${searchAttributeTypeNames[type] ?? String(type)}.`);
  for (const [name, type] of requested) {
    // Temporal logs "Search attribute %s already exists." and skips the name.
    if (Object.hasOwn(existing, name) || mappedAliases.has(name)) continue;
    const used = counts.get(type) ?? 0;
    const limit = searchAttributeTypeLimits[type] ?? 0;
    if (!store.customSearchAttributesAreClusterScoped && used + 1 > limit) {
      throw limitError(type, limit);
    }
    counts.set(type, used + 1);
    additions[name] = type;
  }
  if (!Object.keys(additions).length) return;
  if (!store.customSearchAttributesAreClusterScoped) {
    try {
      assertSearchAttributeTypeLimits(existing, additions, searchAttributeTypeLimits);
      if (!await store.addCustomSearchAttributes(namespace.id, additions, searchAttributeTypeLimits)) {
        throw new RpcError(status.ALREADY_EXISTS, 'One or more search attributes already exist');
      }
    } catch (error) {
      if (error instanceof SearchAttributeTypeLimitExceededError) throw limitError(error.attributeType, error.limit);
      throw error;
    }
    return;
  }
  if (!await store.addCustomSearchAttributes(namespace.id, additions)) {
    throw new RpcError(status.ALREADY_EXISTS, 'One or more search attributes already exist');
  }
}

export async function removeNamespaceSearchAttributes(
  store: SearchAttributeStore,
  namespaceName: unknown,
  suppliedNames: unknown,
): Promise<void> {
  const namespace = await namespaceId(store, namespaceName);
  if (!Array.isArray(suppliedNames) || !suppliedNames.length) {
    throw new RpcError(status.INVALID_ARGUMENT, 'searchAttributes must contain at least one name');
  }
  const requestedNames = [...new Set(suppliedNames.map(name => required(name, 'searchAttributes name')))];
  const aliasToField = new Map(Object.entries(namespace.customSearchAttributeAliases ?? {}).map(([field, alias]) => [alias, field]));
  const names = await removeRegisteredSearchAttributes(store, namespace.id, requestedNames.map(name =>
    aliasToField.get(name) ?? name));
  if (!names.length) return;
  const namespaces = store.customSearchAttributesAreClusterScoped
    ? await store.listNamespaces()
    : [await store.getNamespaceByName(namespace.name)].filter((value): value is NonNullable<typeof value> => value !== undefined);
  for (const entry of namespaces) {
    const aliases = entry.customSearchAttributeAliases ?? {};
    const remaining = Object.fromEntries(Object.entries(aliases).filter(([field]) => !names.includes(field)));
    if (Object.keys(remaining).length === Object.keys(aliases).length) continue;
    await store.updateNamespace({
      id: entry.id,
      name: entry.name,
      description: entry.description,
      ownerEmail: entry.ownerEmail,
      retentionSeconds: entry.retentionSeconds,
      createdAt: entry.createdAt,
      data: entry.data,
      badBinaries: entry.badBinaries,
      state: entry.state,
      replicationConfig: entry.replicationConfig,
      failoverVersion: entry.failoverVersion,
      failoverHistory: entry.failoverHistory,
      isGlobalNamespace: entry.isGlobalNamespace,
      historyArchivalState: entry.historyArchivalState,
      historyArchivalUri: entry.historyArchivalUri,
      visibilityArchivalState: entry.visibilityArchivalState,
      visibilityArchivalUri: entry.visibilityArchivalUri,
      customSearchAttributeAliases: remaining,
    });
  }
}

/**
 * Removes the requested names that are custom search attributes of the namespace and returns them.
 * Like Temporal's `removeSearchAttributeAliases`, a system search attribute is INVALID_ARGUMENT and
 * any other unregistered name is skipped.
 */
async function removeRegisteredSearchAttributes(
  store: SearchAttributeStore,
  namespaceIdValue: string,
  requestedNames: string[],
): Promise<string[]> {
  for (let attempt = 0; attempt < 8; attempt += 1) {
    const existing = await store.listCustomSearchAttributes(namespaceIdValue);
    const names: string[] = [];
    for (const name of requestedNames) {
      if (Object.hasOwn(existing, name)) {
        if (!names.includes(name)) names.push(name);
      } else if (isSystemSearchAttribute(name)) {
        throw new RpcError(status.INVALID_ARGUMENT, `Unable to remove non-custom search attributes: ${name}.`);
      }
    }
    if (!names.length || await store.removeCustomSearchAttributes(namespaceIdValue, names)) return names;
    // A concurrent removal took one of the names away first; recompute what is still registered.
  }
  throw new RpcError(status.ABORTED, 'Custom search attributes changed repeatedly while they were being removed');
}
