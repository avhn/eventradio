import { relative, resolve } from "node:path";
import ts from "typescript";

const printer = ts.createPrinter({ removeComments: true });
const scanner = ts.createScanner(ts.ScriptTarget.Latest, true);

function signature(node) {
  scanner.setText(printer.printNode(ts.EmitHint.Unspecified, node, node.getSourceFile()));
  const tokens = [];
  while (scanner.scan() !== ts.SyntaxKind.EndOfFileToken) tokens.push(scanner.getTokenText());
  return tokens.join(" ");
}

function parts(node, checker) {
  function text(declaration) {
    const imports = new Set();
    function visit(child) {
      if (ts.isIdentifier(child)) {
        const symbol = checker.getSymbolAtLocation(child);
        for (const binding of symbol?.declarations ?? []) {
          const statement = ts.isImportSpecifier(binding)
            ? binding.parent.parent.parent
            : ts.isNamespaceImport(binding)
              ? binding.parent.parent
              : ts.isImportClause(binding)
                ? binding.parent
                : undefined;
          if (statement && ts.isImportDeclaration(statement)) {
            imports.add(`${signature(binding)} from ${signature(statement.moduleSpecifier)}`);
          } else if (ts.isImportEqualsDeclaration(binding)) {
            imports.add(signature(binding));
          }
        }
      }
      ts.forEachChild(child, visit);
    }
    visit(declaration);
    return [signature(declaration), ...[...imports].sort()].join("\n");
  }

  if (ts.isVariableDeclaration(node)) return { text: text(node.parent.parent) };
  if (!ts.isInterfaceDeclaration(node)) return { text: text(node) };
  const header = ts.factory.updateInterfaceDeclaration(
    node,
    node.modifiers,
    node.name,
    node.typeParameters,
    node.heritageClauses,
    [],
  );
  return {
    text: text(header),
    members: node.members.map((member) => ({
      name: member.name && signature(member.name),
      text: text(member),
      optional: Boolean(member.questionToken),
    })),
  };
}

function sameDeclaration(before, after) {
  if (!after || before.text !== after.text) return false;
  const old = before.members ?? [];
  let next = 0;
  for (const member of after.members ?? []) {
    if (old[next]?.text === member.text) next++;
    else if (!member.optional || old.some(({ name }) => name === member.name)) return false;
  }
  return next === old.length;
}

/** Collect declared exports and the local declarations they depend on.
 * @example
 * surface("/tmp/package", { ".": { types: "./dist/index.d.ts" } });
 */
export function surface(folder, exports) {
  const paths = Object.entries(exports).map(([key, entry]) => [key, resolve(folder, entry.types)]);
  const fromPackage = (file) => relative(folder, file).replaceAll("\\", "/");
  const program = ts.createProgram(
    paths.map(([, path]) => path),
    {
      module: ts.ModuleKind.NodeNext,
      strict: true,
      types: [],
      skipLibCheck: true,
    },
  );
  const checker = program.getTypeChecker();
  const result = new Map();
  const seen = new Set();

  function resolveAlias(symbol) {
    return symbol.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol;
  }

  function collect(symbol) {
    const target = resolveAlias(symbol);
    if (seen.has(target)) return;
    seen.add(target);
    for (const node of target.declarations ?? []) {
      const file = node.getSourceFile();
      const path = fromPackage(file.fileName);
      // Exclude standard and optional peer declarations from the package's surface.
      if (!path.startsWith("dist/") || !file.isDeclarationFile) continue;
      const topLevel =
        ts.isSourceFile(node.parent) ||
        (ts.isVariableDeclaration(node) && ts.isSourceFile(node.parent.parent.parent));
      if (!topLevel) continue;
      const name = `${path}: ${target.name}`;
      const signatures = result.get(name) ?? [];
      signatures.push(parts(node, checker));
      result.set(name, signatures);

      function visit(child) {
        if (ts.isIdentifier(child)) {
          const referenced = checker.getSymbolAtLocation(child);
          if (referenced) collect(referenced);
        }
        ts.forEachChild(child, visit);
      }
      ts.forEachChild(node, visit);
    }
  }

  for (const [key, path] of paths) {
    const file = program.getSourceFile(path);
    const symbol = file && checker.getSymbolAtLocation(file);
    if (!symbol) throw new Error(`Missing declarations for ${key}. Check ${path}.`);
    if (program.getSyntacticDiagnostics(file).length) {
      throw new Error(`Invalid declaration syntax in ${path}. Check the package build.`);
    }
    result.set(`entry ${key}`, []);
    for (const statement of file.statements) {
      if (
        ts.isExportDeclaration(statement) &&
        !statement.exportClause &&
        statement.moduleSpecifier
      ) {
        result.set(`${key} re-exports ${signature(statement.moduleSpecifier)}`, [
          { text: statement.isTypeOnly ? "type only" : "export" },
        ]);
      }
    }
    for (const item of checker.getExportsOfModule(symbol)) {
      const target = resolveAlias(item);
      const declarations = target.declarations ?? [];
      const locations = declarations.map((decl) => fromPackage(decl.getSourceFile().fileName));
      if (locations.length === 0) {
        throw new Error(`${key} does not resolve ${item.name}. Check its declaration exports.`);
      }
      const typeOnly = Boolean(checker.getTypeOnlyAliasDeclaration(item));
      result.set(`${key} exports ${item.name}`, [
        { text: JSON.stringify([target.name, [...new Set(locations)], typeOnly]) },
      ]);
      collect(target);
    }
  }
  return result;
}

/** Find removals and signature edits, allowing new exports and distinct optional interface members.
 * @example
 * changes(new Map(), new Map());
 */
export function changes(before, after) {
  const failures = [];
  for (const [name, old] of before) {
    const current = after.get(name);
    if (!current) {
      failures.push({ name, reason: "removed", old });
    } else if (
      old.some((part, i) => !sameDeclaration(part, current[i])) ||
      old.length !== current.length
    ) {
      failures.push({ name, reason: "changed", old, current });
    }
  }
  return failures.sort((left, right) => left.name.localeCompare(right.name));
}
