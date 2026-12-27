import { expect, test } from "bun:test";
import { join } from "node:path";
import fc from "fast-check";
import { fragments, runs } from "./cases.js";

test("invalid listen arguments exit with usage without echoing inputs or starting a connection", async () => {
  const pair = fc.tuple(
    fc.constantFrom("--json", "--header", "--join", "--timeout", "--count", "--unknown"),
    fragments,
  );
  await fc.assert(
    fc.asyncProperty(
      fc.constantFrom("http", "ws", "other"),
      fc.array(pair, { maxLength: 5 }),
      async (scheme, flags) => {
        // A final unknown switch keeps every generated command offline, including valid prefixes.
        const args = flags.flatMap(([flag, parts]) =>
          flag === "--json"
            ? [flag]
            : [
                flag,
                parts
                  .join("")
                  .replaceAll("\0", "")
                  .replace(/\ud800/gu, "\ufffd"),
              ],
        );
        const child = Bun.spawn(
          [
            process.execPath,
            join(import.meta.dir, "../../src/cli.ts"),
            "listen",
            `${scheme}://127.0.0.1:1/`,
            ...args,
            "--invalid",
            "radioMarker",
          ],
          { stdin: "ignore", stdout: "pipe", stderr: "pipe" },
        );
        const [code, out, error] = await Promise.all([
          child.exited,
          new Response(child.stdout).text(),
          new Response(child.stderr).text(),
        ]);
        expect(code).toBe(2);
        expect(out).toBe("");
        expect(error).toBe(
          "Check the eventradio command and arguments. Run eventradio --help for examples.\n",
        );
      },
    ),
    runs(9112, 16),
  );
}, 30000);
