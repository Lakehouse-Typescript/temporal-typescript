import { status } from '@grpc/grpc-js';
import { RpcError } from './transport/grpc.js';
import type { VisibilityQueryExpression, WorkflowFilter } from './domain.js';
import { isSystemSearchAttribute } from './search-attributes.js';

export type SearchAttributeAliases = Record<string, string>;
export type SearchAttributeAliasDirection = 'to-field' | 'to-alias';

function aliasNameMap(aliases: SearchAttributeAliases, direction: SearchAttributeAliasDirection): Map<string, string> {
  return new Map(Object.entries(aliases).map(([field, alias]) =>
    direction === 'to-alias' ? [field, alias] : [alias, field]));
}

export function searchAttributeTypesWithAliases(
  types: Record<string, number>,
  aliases: SearchAttributeAliases | undefined,
): Record<string, number> {
  const result = { ...types };
  for (const [field, alias] of Object.entries(aliases ?? {})) {
    const type = result[field];
    if (type === undefined) continue;
    delete result[field];
    result[alias] = type;
  }
  return result;
}

/** Renames the indexed fields of a SearchAttributes value by alias; the result has the shape of `value`. */
export function remapSearchAttributePayloads<T>(
  value: T,
  aliases: SearchAttributeAliases | undefined,
  direction: SearchAttributeAliasDirection,
  fieldPath = 'searchAttributes',
): T {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return value;
  const attributes = value as Record<string, unknown>;
  const fields = attributes.indexedFields;
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) return value;
  const mappings = aliasNameMap(aliases ?? {}, direction);
  if (mappings.size === 0) return value;
  const remapped: Record<string, unknown> = {};
  for (const [name, payload] of Object.entries(fields as Record<string, unknown>)) {
    const target = mappings.get(name) ?? name;
    if (Object.hasOwn(remapped, target)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `${fieldPath} contains both ${name} and another name that resolves to ${target}`);
    }
    remapped[target] = payload;
  }
  return { ...attributes, indexedFields: remapped } as T;
}

export function remapHistoryEventSearchAttributes(
  event: Record<string, unknown>,
  aliases: SearchAttributeAliases | undefined,
  direction: SearchAttributeAliasDirection,
): Record<string, unknown> {
  let changed = false;
  const result: Record<string, unknown> = { ...event };
  for (const [name, rawAttributes] of Object.entries(event)) {
    if (!name.endsWith('EventAttributes') || !rawAttributes || typeof rawAttributes !== 'object' ||
      Array.isArray(rawAttributes)) continue;
    const attributes = rawAttributes as Record<string, unknown>;
    if (!Object.hasOwn(attributes, 'searchAttributes')) continue;
    result[name] = {
      ...attributes,
      searchAttributes: remapSearchAttributePayloads(
        attributes.searchAttributes, aliases, direction, `${name}.searchAttributes`,
      ),
    };
    changed = true;
  }
  return changed ? result : event;
}

export function remapVisibilityFilterAliases(
  filter: WorkflowFilter,
  aliases: SearchAttributeAliases | undefined,
  direction: SearchAttributeAliasDirection,
): WorkflowFilter {
  const mappings = aliasNameMap(aliases ?? {}, direction);
  if (mappings.size === 0) return filter;
  const mapExpression = (expression: VisibilityQueryExpression): VisibilityQueryExpression => {
    if (expression.kind === 'predicate') {
      return { ...expression, attributeName: mappings.get(expression.attributeName) ?? expression.attributeName };
    }
    if (expression.kind === 'not') return { ...expression, expression: mapExpression(expression.expression) };
    return { ...expression, left: mapExpression(expression.left), right: mapExpression(expression.right) };
  };
  return {
    ...filter,
    ...(filter.visibilityQuery ? { visibilityQuery: mapExpression(filter.visibilityQuery) } : {}),
    ...(filter.orderBy ? {
      orderBy: filter.orderBy.map(order => ({
        ...order,
        attributeName: mappings.get(order.attributeName) ?? order.attributeName,
      })),
    } : {}),
  };
}

export function updateSearchAttributeAliasMap(
  current: SearchAttributeAliases | undefined,
  supplied: unknown,
  registeredAttributes: Record<string, number>,
): SearchAttributeAliases {
  if (!supplied || typeof supplied !== 'object' || Array.isArray(supplied)) {
    throw new RpcError(status.INVALID_ARGUMENT, 'config.customSearchAttributeAliases must be a map');
  }
  const updates = Object.entries(supplied as Record<string, unknown>);
  if (updates.length === 0) return { ...(current ?? {}) };
  const result = { ...(current ?? {}) };
  for (const [field, rawAlias] of updates) {
    if (!/^[A-Za-z][A-Za-z0-9_]{0,254}$/.test(field)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid custom search attribute field ${field}`);
    }
    if (isSystemSearchAttribute(field)) {
      throw new RpcError(status.INVALID_ARGUMENT, `System search attribute ${field} cannot be aliased`);
    }
    if (!Object.hasOwn(registeredAttributes, field)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Search Attribute ${field} is not registered in this Namespace`);
    }
    if (typeof rawAlias !== 'string') {
      throw new RpcError(status.INVALID_ARGUMENT, `Alias for Search Attribute ${field} must be a string`);
    }
    if (rawAlias === '') {
      delete result[field];
      continue;
    }
    if (!/^[A-Za-z][A-Za-z0-9_]{0,254}$/.test(rawAlias)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Invalid Search Attribute alias ${rawAlias}`);
    }
    if (isSystemSearchAttribute(rawAlias)) {
      throw new RpcError(status.INVALID_ARGUMENT, `System Search Attribute ${rawAlias} cannot be used as an alias`);
    }
    if (rawAlias !== field && Object.hasOwn(registeredAttributes, rawAlias)) {
      throw new RpcError(status.INVALID_ARGUMENT,
        `Search Attribute alias ${rawAlias} is already a registered Search Attribute`);
    }
    if (Object.entries(result).some(([otherField, otherAlias]) => otherField !== field && otherAlias === rawAlias)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Search Attribute alias ${rawAlias} is already in use`);
    }
    result[field] = rawAlias;
  }
  return result;
}
