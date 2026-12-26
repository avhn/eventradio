import { expect, test } from "bun:test";
import { dirname, join, resolve } from "node:path";
import manifest from "../package.json";
import { version } from "../src/version.js";

const peers = new Map([
  ["angular.ts", "@angular/core"],
  ["react.ts", "react"],
  ["solid.ts", "solid-js"],
  ["svelte.ts", "svelte"],
  ["vue.ts", "vue"],
]);

test("servers that ask for a version get the one in package.json", () => {
  expect(version).toBe(manifest.version);
});

test("installing the package brings no dependencies and all frameworks are optional", () => {
  for (const field of [
    "dependencies",
    "optionalDependencies",
    "bundleDependencies",
    "bundledDependencies",
  ]) {
    expect(manifest).not.toHaveProperty(field);
  }
  expect(Object.keys(manifest.peerDependencies).sort()).toEqual([...peers.values()].sort());
  expect(Object.fromEntries([...peers.values()].map((name) => [name, { optional: true }]))).toEqual(
    manifest.peerDependenciesMeta,
  );
});

const root = resolve(import.meta.dir, "../src");
const files = [...new Bun.Glob("**/*.{ts,tsx,js,jsx,mts,mjs,cts,cjs}").scanSync(root)];
const own = new Set(files.map((file) => join(root, file.replace(/\.tsx?$/, ".js"))));
const scanner = new Bun.Transpiler({ loader: "ts" });

test("only bindings import their own optional peer and only the command reads files", async () => {
  expect(files).toContain("index.ts");
  for (const file of files) {
    const path = join(root, file);
    const code = await Bun.file(path).text();
    // The scanner accepts modules, but not a command's first line.
    const source = file === "cli.ts" ? code.replace(/^#!\/usr\/bin\/env node\n/, "") : code;
    const imports = new Set(scanner.scanImports(source).map((item) => item.path));
    // Bun drops type-only imports and re-exports. They still reach an app through declarations.
    for (const match of code.matchAll(/\b(?:from\s*|import\s*\(\s*)["']([^"']+)["']/g)) {
      imports.add(match[1]!);
    }
    expect(code, file).not.toMatch(/\b(?:require|import)\s*\((?!\s*["'])/);
    for (const name of imports) {
      if (peers.get(file) === name || (file === "svelte.ts" && name === "svelte/store")) continue;
      if (file === "cli.ts" && name === "node:fs/promises") continue;
      const local = /^\.\.?\//.test(name) && own.has(resolve(dirname(path), name));
      expect(local, `${file} imports ${name}`).toBe(true);
    }
  }
});
