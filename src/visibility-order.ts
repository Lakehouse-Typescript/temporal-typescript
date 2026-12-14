/** Version included in visibility page tokens when order semantics change. */
export const visibilitySortOrderVersion = 3;

/** Version included in standalone activity and Nexus page tokens when local ordering semantics change. */
export const standaloneExecutionSortOrderVersion = 1;

/** Compare keyword values by UTF-8 bytes, matching visibility store ordering. */
export function compareVisibilityStrings(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}
