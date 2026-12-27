import { bun, root, run } from "./verify-workspace.js";

const files = [...new Bun.Glob("tests/*-browser.ts").scanSync(root)].sort();
if (files.length === 0) throw new Error("No browser scripts found. Check tests/*-browser.ts.");
const failures: unknown[] = [];
for (const file of files) {
  console.log(`Checking ${file} in Chrome.`);
  try {
    // Devtools accepts an optional screenshot directory, so pass no flag to it.
    const args =
      file === "tests/angular-browser.ts" || file === "tests/tabs-browser.ts" ? ["--chrome"] : [];
    run([bun, file, ...args]);
  } catch (error) {
    failures.push(error);
  }
}
if (failures.length) throw new AggregateError(failures, "Check the failed Chrome scripts.");
