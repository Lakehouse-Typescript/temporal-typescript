/** Apply PostgreSQL's locale-independent byte ordering to visibility string expressions. */
export function postgresOrdinalText(expression: string): string {
  return `(${expression}) COLLATE "C"`;
}
