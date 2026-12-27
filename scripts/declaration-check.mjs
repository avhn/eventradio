import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { accepted } from "./declaration-policy.mjs";
import { changes, surface } from "./declaration-surface.mjs";

const exports = (folder) =>
  JSON.parse(readFileSync(resolve(folder, "package.json"), "utf8")).exports;
const [, , old, next] = process.argv;
const before = surface(old, exports(old));
const after = surface(next, exports(next));
const differences = changes(before, after);
const unused = new Set(Object.keys(accepted));
for (const difference of differences) {
  const { name, reason } = difference;
  // An exception must not silently allow later edits to the same declaration.
  const fingerprint = createHash("sha256")
    .update(JSON.stringify(difference))
    .digest("hex")
    .slice(0, 16);
  const key = `${name} ${reason} (${fingerprint})`;
  const evidence = accepted[key];
  if (evidence) unused.delete(key);
  else process.exitCode = 1;
  console.log(key + (evidence ? `: ${evidence}` : ""));
}
for (const stale of unused) {
  console.error(`Unused declaration exception: ${stale}. Update the compatibility list.`);
  process.exitCode = 1;
}
if (!process.exitCode) console.log(`Checked ${before.size} released declaration entries.`);
