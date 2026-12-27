import { strict as assert } from "node:assert";
import { resolve } from "node:path";
import { changes, surface } from "./declaration-surface.mjs";

const exports = { ".": { types: "./dist/index.d.ts" } };
const expected = `
export interface Config {
  readonly mode: "fast" | "slow";
  readonly name?: string;
}
export declare function start(config: Config): void;
export declare function start(timeout: number): void;
`;
async function example(name, content, entries = exports) {
  const folder = resolve(name);
  await Bun.write(resolve(folder, "dist/index.d.ts"), content);
  return surface(folder, entries);
}
const before = await example("witness-before", expected);
const added = await example(
  "witness-additive",
  expected.replace("readonly mode", "readonly label?: string; readonly mode") +
    "\n/** Another name. */ export type New = string;",
);
assert.deepEqual(changes(before, added), []);
const narrowed = await example("witness-narrowed", expected.replace(' | "slow"', ""));
assert.deepEqual(
  changes(before, narrowed).map(({ name }) => name),
  ["dist/index.d.ts: Config"],
);
const required = await example(
  "witness-required",
  expected.replace("readonly mode", "readonly url: URL; readonly mode"),
);
assert.deepEqual(
  changes(before, required).map(({ name }) => name),
  ["dist/index.d.ts: Config"],
);
const removedOptional = await example(
  "witness-optional-removed",
  expected.replace("  readonly name?: string;\n", ""),
);
assert.deepEqual(
  changes(before, removedOptional).map(({ name, reason }) => [name, reason]),
  [["dist/index.d.ts: Config", "changed"]],
);
const removed = await example(
  "witness-removed",
  expected
    .split("\n")
    .filter((line) => !line.includes("function start"))
    .join("\n"),
);
assert.deepEqual(
  changes(before, removed).map(({ name }) => name),
  [". exports start", "dist/index.d.ts: start"],
);
const missingOverload = await example(
  "witness-overload",
  expected.replace("export declare function start(timeout: number): void;", ""),
);
assert.deepEqual(
  changes(before, missingOverload).map(({ name }) => name),
  ["dist/index.d.ts: start"],
);
const noEntry = await example("witness-no-entry", "", {});
assert(changes(before, noEntry).some(({ name }) => name === "entry ."));
const typeOnly = await example(
  "witness-type",
  expected.replaceAll("export declare function start", "declare function start") +
    "\nexport type { start };",
);
assert(changes(before, typeOnly).some(({ name }) => name === ". exports start"));
const helper =
  "interface Bound { limit: number }\nexport declare function accept(bound: Bound): void;";
assert.deepEqual(
  changes(
    await example("witness-helper", helper),
    await example("witness-helper-narrowed", helper.replace("limit: number", "limit: 1")),
  ).map(({ name }) => name),
  ["dist/index.d.ts: Bound"],
);
async function importCase(name, target) {
  const folder = resolve(name);
  await Bun.write(resolve(folder, "dist/wide.d.ts"), 'export type Range = "wide" | "narrow";');
  await Bun.write(resolve(folder, "dist/tight.d.ts"), 'export type Range = "narrow";');
  return example(
    name,
    `
    export { type Range } from "./wide.js";
    import type { Range as Input } from "./${target}.js";
    export declare function accept(input: Input): void;
  `,
  );
}
assert(
  changes(
    await importCase("witness-import-old", "wide"),
    await importCase("witness-import-new", "tight"),
  ).some(({ name }) => name === "dist/index.d.ts: accept"),
);
console.log(
  "Declaration witnesses passed: additions, narrowing, removals, type-only exports and referenced helpers.",
);
