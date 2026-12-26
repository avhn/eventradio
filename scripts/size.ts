// Measure the built ESM as an app would, after tree shaking, without the React peer.
import { resolve } from "node:path";
import { exports } from "../package.json";

const budgets = [
  ["eventradio", exports["."], 6300],
  ["eventradio/local", exports["./local"], 500],
  ["eventradio/websocket", exports["./websocket"], 2400],
  ["eventradio/socket-io", exports["./socket-io"], 2500],
  ["eventradio/sse", exports["./sse"], 2900],
  ["eventradio/poll", exports["./poll"], 1700],
  ["eventradio/query", exports["./query"], 2200],
  ["eventradio/store", exports["./store"], 1000],
  ["eventradio/react", exports["./react"], 1400],
  ["eventradio/resume", exports["./resume"], 950],
  ["eventradio/push", exports["./push"], 950],
  ["eventradio/push/worker", exports["./push/worker"], 500],
  ["eventradio/testing", exports["./testing"], 1400],
  ["eventradio/testing/contract", exports["./testing/contract"], 8500],
] as const;
const combined = "createClient + webSocket";
const app = resolve(import.meta.dir, "../consumer.js");

async function measure(code: string) {
  const build = await Bun.build({
    entrypoints: [app],
    files: { [app]: code },
    target: "browser",
    format: "esm",
    minify: true,
    external: ["react"],
  });
  if (!build.success || !build.outputs.length) throw new AggregateError(build.logs, code);
  let minified = 0,
    gzip = 0;
  for (const output of build.outputs) {
    const bytes = new Uint8Array(await output.arrayBuffer());
    minified += bytes.byteLength;
    const compressed = Bun.gzipSync(bytes, { level: 9 }) as Uint8Array;
    gzip += compressed.byteLength;
  }
  return { minified, gzip };
}

const readme = Bun.file(resolve(import.meta.dir, "../README.md"));
const text = (await readme.exists()) ? await readme.text() : undefined;
function compare(name: string, bytes: number) {
  if (text === undefined) return;
  const kb = (bytes / 1000).toFixed(1);
  const rows = text.matchAll(/^\|\s*([^|]+)\|\s*([\d.]+)\s*(kB|bytes|B)\b/gm);
  const row = [...rows].find(([, title]) => {
    const label = title!.replaceAll("`", "").trim();
    return name === combined
      ? /createClient.*webSocket/.test(label)
      : label.split(/[ ,]/)[0] === name;
  });
  const badge = name === "eventradio" && /badge\/core-([\d.]+)%20kB/.exec(text);
  if (
    !row ||
    Number(row[2]) !== (row[3] === "kB" ? Number(kb) : bytes) ||
    (badge && Number(badge[1]) !== Number(kb))
  ) {
    console.error(
      `README.md: Give ${name} as ${(bytes / 1000).toFixed(1)} kB (${bytes} bytes) in the size table.`,
    );
    process.exitCode = 1;
  }
}

async function check(name: string, code: string, budget: number) {
  const size = await measure(code);
  console.log(`${name}: ${size.minified} bytes minified, ${size.gzip} of ${budget} bytes gzip`);
  if (name === "eventradio" && size.gzip > 5000)
    console.log("The core is above the 5000 byte target.");
  if (size.gzip > budget) {
    console.error(`${name} exceeds its gzip budget by ${size.gzip - budget} bytes.`);
    process.exitCode = 1;
  }
  compare(name, size.gzip);
  return size;
}

for (const [name, entry, budget] of budgets) {
  const code = `export * from "${entry.default}";`;
  const size = await check(name, code, budget);
  if (name !== "eventradio") continue;
  const unused = budgets.slice(1).map(([, other]) => `import "${other.default}";`);
  const shaken = await measure([code, ...unused].join("\n"));
  if (shaken.minified !== size.minified)
    throw new Error("Unused entry points changed the core bundle. Check for side effects.");
}
await check(
  combined,
  `export { createClient } from "${exports["."].default}";
export { webSocket } from "${exports["./websocket"].default}";`,
  7700,
);
