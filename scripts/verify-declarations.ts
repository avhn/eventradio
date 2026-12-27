import { cp, mkdir, symlink } from "node:fs/promises";
import { join } from "node:path";
import { bun, offline, pack, root, run, workspace } from "./verify-workspace.js";

const baseline = "bfb56d49dde3054ff58c35379fc84e576678e753"; // 0.9.0, before its tag was available.
const folder = await workspace("declarations");
const old = join(folder, "previous");
const next = join(folder, "package");
await mkdir(old);
run([
  "git",
  "archive",
  "--format=tar",
  `--output=${join(folder, "previous.tar")}`,
  baseline,
  "src",
  "tsconfig.json",
  "package.json",
]);
run(["tar", "-xf", join(folder, "previous.tar"), "-C", old]);
await symlink(join(root, "node_modules"), join(old, "node_modules"), "junction");
const sources = [...new Bun.Glob("src/*.ts").scanSync(old)].sort();
run([bun, "build", "--root", "./src", ...sources, "--no-bundle", "--dts", "--outdir", "dist"], old);
pack(folder);
run(["tar", "-xzf", join(folder, "eventradio.tgz"), "-C", folder]);
await Bun.write(
  join(folder, "package.json"),
  JSON.stringify({ private: true, devDependencies: { typescript: "5.4.5" } }),
);
await Bun.write(join(folder, "bunfig.toml"), "[install]\nminimumReleaseAge = 1209600\n");
run([bun, "install", "--ignore-scripts", ...offline], folder);
for (const name of ["surface", "policy", "cases", "check"]) {
  const file = `declaration-${name}.mjs`;
  await cp(join(import.meta.dir, file), join(folder, file));
}
run([bun, "declaration-cases.mjs"], folder);
run([bun, "declaration-check.mjs", old, next], folder);
