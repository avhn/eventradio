// Generate docs/api.md from the declarations an app gets. Run `bun run docs` after editing src.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import manifest from "../package.json";

const root = join(import.meta.dir, "..");
const introduction = `# API reference

These are the exports of each entry point. The descriptions come from the comments your editor shows. Each example includes its imports and is checked separately.`;

interface Entry {
  name: string;
  type: boolean;
  code: string;
  text: string;
  examples: string[];
}

// Bun writes each declaration at the left margin and indents its members. Follow re-exports
// rather than documenting every helper that happens to live next to a public function.
async function entriesOf(file: string, names?: string[]): Promise<Entry[]> {
  const declarations = await Bun.file(file).text();
  const entries: Entry[] = [];
  const blocks = declarations.trim().split(/\n(?=\/\*\*|\w)/);
  const aliases = blocks.filter((block) =>
    /^(?:type |declare const \w+: unique symbol;)/.test(block),
  );
  let comment = "";
  for (const block of blocks) {
    if (block.startsWith("/**")) {
      comment = block
        .slice(3, -2)
        .replace(/^ \* ?/gm, "")
        .trim();
      continue;
    }
    const doc = comment;
    comment = "";
    if (!block.startsWith("export ") || block === "export {};") continue;
    // A local type export can share a private constraint between entry points.
    if (/^export type \{[^}]*\};$/.test(block)) continue;
    const reexport = /^export (?:type )?(\*|\{.*\}) from "(.*)\.js";$/s.exec(block);
    if (reexport) {
      const selected =
        reexport[1] === "*"
          ? undefined
          : reexport[1]!
              .slice(1, -1)
              .split(",")
              .map((item) => item.trim().replace(/^type /, ""));
      const all = await entriesOf(join(dirname(file), `${reexport[2]}.d.ts`), selected);
      if (!selected) entries.push(...all);
      else {
        for (const name of selected) {
          const found = all.filter((candidate) => candidate.name === name);
          if (!found.length) throw new Error(`Cannot find the declaration of ${name} in ${file}.`);
          entries.push(...found);
        }
      }
      continue;
    }
    const declaration = /^export (?:declare )?(interface|type|function|const) (\w+)/.exec(block);
    if (!declaration) throw new Error(`Cannot document this export in ${file}: ${block}`);
    const [, kind, name] = declaration;
    if (names && !names.includes(name!)) continue;
    const code = block.slice("export ".length);
    const last = entries.at(-1);
    if (last && last.name === name && kind === "function" && !doc) {
      last.code += `\n${code}`;
      continue;
    }
    const [text = "", ...examples] = doc.split(/\s+@example\s+/);
    entries.push({
      name: name!,
      type: kind === "type" || kind === "interface",
      code,
      text: text.replace(/(?<=\S)\n(?!\n|- ) */g, " "),
      examples,
    });
  }
  // Include helpers from all overloads, including those used by another helper.
  const used = new Set<string>();
  for (const entry of entries) {
    for (;;) {
      const helper = aliases.find((alias) => {
        const local = /^(?:type|declare const) (\w+)/.exec(alias)![1];
        return !used.has(alias) && new RegExp(`\\b${local}\\b`).test(entry.code);
      });
      if (!helper) break;
      used.add(helper);
      entry.code = `${helper}\n\n${entry.code}`;
    }
  }
  return entries;
}

async function load() {
  // `bun test` also runs in a clean checkout, or alongside a build that replaces dist.
  const directory = await mkdtemp(join(tmpdir(), "eventradio-docs-"));
  try {
    const files = [...new Bun.Glob("src/*.ts").scanSync(root)];
    const command = [
      process.execPath,
      "build",
      "--root",
      "src",
      ...files,
      "--no-bundle",
      "--dts",
      "--outdir",
      directory,
    ];
    const result = Bun.spawnSync(command, { cwd: root });
    if (!result.success) throw new Error(result.stdout.toString() + result.stderr.toString());
    const sections = [];
    for (const [key, { types }] of Object.entries(manifest.exports)) {
      const path = manifest.name + key.slice(1);
      const entries = await entriesOf(join(directory, types.slice("./dist/".length)));
      for (const entry of entries) {
        if (!entry.text || !entry.examples.length || entry.examples.some((code) => !code.trim())) {
          throw new Error(`${path}: Give ${entry.name} a doc comment with an @example.`);
        }
      }
      entries.sort((a, b) => Number(a.type) - Number(b.type));
      const names = [...new Set(entries.map((entry) => entry.name))];
      const symbols = names.map((name) => {
        const overloads = entries.filter((entry) => entry.name === name);
        const type = overloads[0]!.type;
        return { name, type, overloads };
      });
      sections.push({ path, symbols });
    }
    // Heading IDs are shared by the whole page and fold case.
    const values = new Set(
      sections.flatMap(({ symbols }) =>
        symbols.filter(({ type }) => !type).map(({ name }) => name.toLowerCase()),
      ),
    );
    const used = new Set(sections.map(({ path }) => path.toLowerCase().replaceAll("/", "")));
    used.add("api-reference");
    return sections.map(({ path, symbols }) => ({
      path,
      symbols: symbols.map((symbol) => {
        const name = symbol.name.toLowerCase();
        const kind = symbol.type && values.has(name) ? " type" : "";
        const slug = (suffix: string) => (name + suffix).replace(/[()/]/g, "").replaceAll(" ", "-");
        let suffix = kind;
        // Bindings share names. Say which entry point a repeated name belongs to.
        if (used.has(slug(suffix))) suffix += ` (${path.slice(manifest.name.length + 1)})`;
        const base = suffix;
        for (let n = 2; used.has(slug(suffix)); n++) suffix = `${base} ${n}`;
        const anchor = slug(suffix);
        used.add(anchor);
        return { ...symbol, suffix, anchor };
      }),
    }));
  } finally {
    await rm(directory, { recursive: true });
  }
}

const fence = (code: string) => `\`\`\`${/\/>|<\//.test(code) ? "tsx" : "ts"}\n${code}\n\`\`\``;

/** Render the reference without changing the checked-in copy.
 * @example
 * const markdown = await reference();
 */
export async function reference() {
  const sections = await load();
  function example(code: string, owner: (typeof sections)[number]) {
    const imports: string[] = [];
    for (const { path, symbols } of sections) {
      const names = symbols
        .filter(
          ({ name }) =>
            path === owner.path || !owner.symbols.some((symbol) => symbol.name === name),
        )
        .filter(({ name }) => new RegExp(`(?<![.\\w])${name}\\b(?!\\s*:)`).test(code))
        .map(({ type, name }) => (type ? `type ${name}` : name));
      if (names.length) imports.push(`import { ${names.join(", ")} } from "${path}";`);
    }
    return fence(`${imports.join("\n")}\n\n${code}`);
  }
  const index = sections.map(({ path, symbols }) => {
    const links = symbols.map(({ name, anchor }) => `[\`${name}\`](#${anchor})`);
    return `- \`${path}\`: ${links.join(", ")}`;
  });
  const body = sections.flatMap((section) => [
    `## \`${section.path}\``,
    ...section.symbols.flatMap(({ name, suffix, overloads }) => [
      `### \`${name}\`${suffix}`,
      ...overloads.flatMap(({ text, code, examples }) => [
        text,
        fence(code),
        ...examples.flatMap((snippet) => ["Example:", example(snippet, section)]),
      ]),
    ]),
  ]);
  const command = [process.execPath, "fmt", "--no-script", "--stdin-filepath=docs/api.md"];
  const { stdout, stderr, success } = Bun.spawnSync(command, {
    cwd: root,
    stdin: Buffer.from([introduction, index.join("\n"), ...body].join("\n\n")),
  });
  if (!success) throw new Error(stderr.toString());
  return stdout.toString();
}

/** Read the standalone examples exactly as they appear in the reference.
 * @example
 * const sources = examples(await reference());
 */
export function examples(markdown: string) {
  const blocks = [...markdown.matchAll(/^Example:\n\n```tsx?\n([^]*?)^```$/gm)];
  if (!blocks.length || blocks.length !== markdown.match(/^Example:$/gm)?.length) {
    throw new Error("Could not read every example in docs/api.md. Check the code fences.");
  }
  return blocks.map((block) => block[1]!);
}

if (import.meta.main) await Bun.write(join(root, "docs/api.md"), await reference());
