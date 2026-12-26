import { expect, test } from "bun:test";
import { examples, reference } from "../scripts/api.js";
import { compile, patience } from "./compile.js";

const markdown = await reference();

test("the API reference matches the doc comments (run `bun run docs`)", async () => {
  const file = Bun.file(`${import.meta.dir}/../docs/api.md`);
  expect(await file.text()).toBe(markdown);
});

test(
  "every example in the API reference compiles on its own",
  async () => {
    const sources = examples(markdown);
    expect(sources.length).toBeGreaterThanOrEqual(markdown.match(/^### /gm)!.length);
    expect(await compile(sources)).toContain("No type errors");
  },
  patience,
);

test("the local example delivers the event it sends", () => {
  const code = examples(markdown).find((example) => example.includes('from "eventradio/local"'));
  if (!code) throw new Error("Include an example for local.");
  const result = Bun.spawnSync([process.execPath, "-e", code], { cwd: `${import.meta.dir}/..` });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
  expect(result.stdout.toString().trim()).toBe("3");
});
