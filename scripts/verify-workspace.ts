import { rmSync } from "node:fs";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

/** Locate the package under test.
 * @example
 * join(root, "package.json");
 */
export const root = join(import.meta.dir, "..");
/** Use the same Bun installation for every child.
 * @example
 * run([bun, "--version"]);
 */
export const bun = process.execPath;
/** Forward an offline install request to each staged consumer.
 * @example
 * const install = [bun, "install", ...offline];
 */
export const offline = process.env.BUN_CONFIG_OFFLINE ? ["--offline"] : [];

/** Run a verification command to completion and preserve its output.
 * @example
 * run([bun, "--version"]);
 */
export function run(command: string[], cwd = root) {
  const result = Bun.spawnSync(command, {
    cwd,
    env: { ...process.env, PWD: cwd },
    stdout: "inherit",
    stderr: "inherit",
  });
  if (!result.success)
    throw new Error(`Check ${command.join(" ")} in ${cwd} (exit ${result.exitCode}).`);
}

/** Stage a clean consumer outside the checkout. Its files stay for diagnosis only after a failure.
 * @example
 * const app = await workspace("consumer");
 */
export async function workspace(name: string) {
  const base = process.env.EVENTRADIO_VERIFY_TMP ?? tmpdir();
  const path = await mkdtemp(join(base, `eventradio-${name}-`));
  console.log(`Verification workspace: ${path}`);
  process.once("exit", (code) => {
    if (code === 0) rmSync(path, { recursive: true, force: true });
  });
  return path;
}

/** Pack the existing build into a consumer's staging directory.
 * @example
 * pack(await workspace("packed"));
 */
export function pack(folder: string) {
  run([
    bun,
    "pm",
    "pack",
    "--ignore-scripts",
    "--quiet",
    "--filename",
    join(folder, "eventradio.tgz"),
  ]);
}
