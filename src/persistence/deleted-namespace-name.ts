/**
 * Temporal renames a namespace when it is deleted, so its name is free again while its data is reclaimed. The new
 * name is `<name>-deleted-<first 5 characters of the ID>`, using more of the ID if that name is taken (upstream
 * GenerateDeletedNamespaceNameActivity). Earlier versions of this server used `__deleted__<uuid>`; replication still
 * accepts that form so tombstones written by them apply.
 */
const initialSuffixLength = 5;
const legacyDeletedNamespacePrefix = '__deleted__';

/** Candidate deleted names for a namespace, shortest first. */
export function* deletedNamespaceNameCandidates(id: string, name: string): Generator<string> {
  for (let length = initialSuffixLength; length < id.length; length++) {
    yield `${name}-deleted-${id.slice(0, length)}`;
  }
}

/** Whether `name` already is the deleted name of the namespace with this ID (deleting it again keeps it). */
export function isDeletedNamespaceName(id: string, name: string): boolean {
  for (let length = initialSuffixLength; length < id.length; length++) {
    if (name.endsWith(`-deleted-${id.slice(0, length)}`)) return true;
  }
  return false;
}

/** Whether renaming namespace `id` from `previousName` to `newName` is the rename that marks it deleted. */
export function isDeletedNamespaceRename(id: string, previousName: string, newName: string): boolean {
  if (newName.startsWith(legacyDeletedNamespacePrefix)) return true;
  for (const candidate of deletedNamespaceNameCandidates(id, previousName)) {
    if (candidate === newName) return true;
  }
  return false;
}
