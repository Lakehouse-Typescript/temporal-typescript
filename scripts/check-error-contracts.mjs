import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, extname, join, relative, resolve, sep } from 'node:path';
import process from 'node:process';
import { parse } from '@babel/parser';

const sourceRoot = resolve('src');
const catalogFile = join(sourceRoot, 'error-catalog.ts');
const problems = [];

function sourceFiles(directory) {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const file = join(directory, entry.name);
    if (entry.isDirectory()) {
      return sourceFiles(file);
    }
    return /\.(?:ts|tsx|mts)$/.test(entry.name) &&
      !entry.name.endsWith('.d.ts')
      ? [file]
      : [];
  });
}

function statements(file) {
  return parse(readFileSync(file, 'utf8'), {
    sourceType: 'module',
    plugins: [
      'typescript',
      'decorators-legacy',
      ...(extname(file) === '.tsx' ? ['jsx'] : []),
    ],
    errorRecovery: true,
    allowUndeclaredExports: true,
  }).program.body;
}

function name(node) {
  if (node?.type === 'Identifier') {
    return node.name;
  }
  if (node?.type === 'StringLiteral') {
    return node.value;
  }
  if (node?.type === 'MemberExpression') {
    return name(node.property);
  }
  return undefined;
}

function display(file) {
  return relative(sourceRoot, file).split(sep).join('/');
}

function resolveSource(from, specifier) {
  if (!specifier?.startsWith('.')) {
    return undefined;
  }
  const base = resolve(dirname(from), specifier);
  const stem = base.replace(/\.(?:js|mjs|cjs)$/, '');
  return [base, `${stem}.ts`, `${stem}.tsx`, `${stem}.mts`].find((file) => {
    try {
      return statSync(file).isFile();
    } catch {
      return false;
    }
  });
}

function isNumeric(type) {
  return (
    type?.type === 'TSNumberKeyword' ||
    type?.type === 'TSBigIntKeyword' ||
    (type?.type === 'TSUnionType' && type.types.some(isNumeric))
  );
}

function isInternal(node) {
  return node.leadingComments?.some((comment) =>
    /@internal\b/.test(comment.value),
  );
}

function isErrorClass(node) {
  const className = name(node.id);
  const base = name(node.superClass);
  return (
    className &&
    (/(?:Error|Exception)$/.test(className) || base?.endsWith('Error'))
  );
}

const registered = new Set();
for (const statement of statements(catalogFile)) {
  if (
    statement.type !== 'ExportNamedDeclaration' ||
    !statement.source ||
    statement.exportKind === 'type'
  ) {
    continue;
  }
  const file = resolveSource(catalogFile, statement.source.value);
  if (!file) {
    problems.push(
      `Unresolved error catalog source ${statement.source.value}`,
    );
    continue;
  }
  for (const specifier of statement.specifiers) {
    if (specifier.type === 'ExportSpecifier') {
      registered.add(`${file}:${name(specifier.local)}`);
    }
  }
}

for (const file of sourceFiles(sourceRoot)) {
  if (file === catalogFile) {
    continue;
  }
  const body = statements(file);
  const exports = new Map();
  for (const statement of body) {
    if (
      statement.type !== 'ExportNamedDeclaration' ||
      statement.source ||
      statement.exportKind === 'type'
    ) {
      continue;
    }
    for (const specifier of statement.specifiers) {
      if (specifier.type === 'ExportSpecifier') {
        exports.set(name(specifier.local), name(specifier.exported));
      }
    }
  }
  for (const statement of body) {
    const exported =
      statement.type === 'ExportNamedDeclaration' ||
      statement.type === 'ExportDefaultDeclaration';
    const declaration = exported ? statement.declaration : statement;
    if (!declaration) {
      continue;
    }
    if (
      declaration.type === 'ClassDeclaration' &&
      !isInternal(statement) &&
      !isInternal(declaration) &&
      isErrorClass(declaration)
    ) {
      const local = name(declaration.id);
      let publicName = exports.get(local);
      if (exported) {
        publicName = local;
      }
      if (statement.type === 'ExportDefaultDeclaration') {
        publicName = 'default';
      }
      if (publicName && !registered.has(`${file}:${publicName}`)) {
        const location = `${display(file)}:${declaration.loc.start.line}`;
        problems.push(
          `${location} ${publicName} is missing from the error catalog`,
        );
      }
    }
    if (
      declaration.type !== 'TSInterfaceDeclaration' &&
      declaration.type !== 'TSTypeAliasDeclaration'
    ) {
      continue;
    }
    const limitType = name(declaration.id);
    if (
      ![
        'Limits',
        'LimitOptions',
        'PaginationOptions',
        'TimeoutOptions',
        'RateLimitOptions',
      ].some((suffix) => limitType?.endsWith(suffix))
    ) {
      continue;
    }
    const members =
      declaration.type === 'TSInterfaceDeclaration'
        ? declaration.body.body
        : (declaration.typeAnnotation?.members ?? []);
    for (const member of members) {
      if (
        member.type !== 'TSPropertySignature' ||
        !isNumeric(member.typeAnnotation?.typeAnnotation)
      ) {
        continue;
      }
      const property = name(member.key);
      if (
        ['timeout', 'duration', 'delay', 'interval', 'timelimit'].some(
          (suffix) => property?.toLowerCase().endsWith(suffix),
        ) ||
        /^(?:maxSize|sizeLimit|maxMemory|memoryLimit)$/i.test(
          property ?? '',
        ) ||
        (limitType.endsWith('RateLimitOptions') &&
          /^(?:rate|rateLimit|maxRate)$/i.test(property ?? ''))
      ) {
        const location = `${display(file)}:${member.loc.start.line}`;
        problems.push(
          `${location} ${limitType}.${property} needs a unit or resource name`,
        );
      }
    }
  }
}

if (problems.length) {
  process.stderr.write(`${problems.join('\n')}\n`);
  process.exitCode = 1;
}
