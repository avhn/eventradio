import { expect, test } from "bun:test";
import { dirname, join, resolve } from "node:path";
import manifest from "../package.json";

test("installing the package brings no dependencies and React is an optional peer", () => {
  for (const field of [
    "dependencies",
    "optionalDependencies",
    "bundleDependencies",
    "bundledDependencies",
  ]) {
    expect(manifest).not.toHaveProperty(field);
  }
  expect(manifest.peerDependencies).toEqual({ react: ">=18" });
  expect(manifest.peerDependenciesMeta).toEqual({ react: { optional: true } });
});

const root = resolve(import.meta.dir, "../src");
const files = [...new Bun.Glob("**/*.{ts,tsx,js,jsx,mts,mjs,cts,cjs}").scanSync(root)];
const own = new Set(files.map((file) => join(root, file.replace(/\.tsx?$/, ".js"))));
const scanner = new Bun.Transpiler({ loader: "ts" });

test("only the React entry imports anything outside src, and only React", async () => {
  expect(files).toContain("index.ts");
  for (const file of files) {
    const path = join(root, file);
    const code = await Bun.file(path).text();
    const imports = new Set(scanner.scanImports(code).map((item) => item.path));
    // Bun drops type-only imports and re-exports. They still reach an app through declarations.
    for (const match of code.matchAll(/\b(?:from\s*|import\s*\(\s*)["']([^"']+)["']/g)) {
      imports.add(match[1]!);
    }
    expect(code, file).not.toMatch(/\b(?:require|import)\s*\((?!\s*["'])/);
    for (const name of imports) {
      if (file === "react.ts" && name === "react") continue;
      const local = /^\.\.?\//.test(name) && own.has(resolve(dirname(path), name));
      expect(local, `${file} imports ${name}`).toBe(true);
    }
  }
});
