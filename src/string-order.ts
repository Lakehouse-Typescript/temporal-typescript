/** Compare strings by their UTF-16 code units, independent of the host locale. */
export function compareStringsOrdinal(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
