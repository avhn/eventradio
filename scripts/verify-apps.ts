import { cp, mkdir } from "node:fs/promises";
import { basename, dirname, join, relative } from "node:path";
import { bun, offline, pack, root, run, workspace } from "./verify-workspace.js";

const apps = [...new Bun.Glob("examples/apps/*/package.json").scanSync(root)].sort();
if (apps.length === 0) throw new Error("No example apps found. Check examples/apps.");
const stage = await workspace("apps");
await Bun.write(join(stage, "bunfig.toml"), "[install]\nminimumReleaseAge = 1209600\n");
const examples = join(stage, "examples");
await mkdir(examples);
pack(examples);
const failures: unknown[] = [];
for (const manifest of [...apps, "examples/moving/package.json"]) {
  const path = dirname(manifest);
  const source = join(root, path);
  const app = join(stage, path);
  console.log(`Checking ${path} against the packed package.`);
  await cp(source, app, {
    recursive: true,
    filter: (path) =>
      path === source || !["node_modules", "dist", ".next", ".expo"].includes(basename(path)),
  });
  try {
    // The lock file names the last release. Check it, then put the packed package in its place.
    run([bun, "install", "--frozen-lockfile", "--ignore-scripts", ...offline], app);
    const packed = relative(app, join(examples, "eventradio.tgz")).replaceAll("\\", "/");
    run([bun, "add", "--exact", "--ignore-scripts", ...offline, `eventradio@file:${packed}`], app);
  } catch (error) {
    failures.push(error);
    continue;
  }
  for (const check of [path === "examples/moving" ? "check" : "typecheck", "test"]) {
    try {
      run([bun, "run", check], app);
    } catch (error) {
      failures.push(error);
    }
  }
}
if (failures.length) throw new AggregateError(failures, "Check the failed example apps.");
