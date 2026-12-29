// Measure the built ESM as an app would, after tree shaking, without framework peers.
import { resolve } from "node:path";
import { bin, exports, peerDependencies } from "../package.json";

// Every budget has about one percent of headroom above its last measurement.
const budgets = [
  ["eventradio", exports["."], 8850],
  ["eventradio/angular", exports["./angular"], 1821],
  ["eventradio/trace", exports["./trace"], 994],
  ["eventradio/devtools", exports["./devtools"], 5393],
  ["eventradio/mcp", exports["./mcp"], 4850],
  ["eventradio/local", exports["./local"], 434],
  ["eventradio/ordered", exports["./ordered"], 4325],
  ["eventradio/websocket", exports["./websocket"], 3150],
  ["eventradio/worker", exports["./worker"], 7425],
  ["eventradio/server", exports["./server"], 4200],
  ["eventradio/graphql", exports["./graphql"], 4175],
  ["eventradio/socket-io", exports["./socket-io"], 4950],
  ["eventradio/signalr", exports["./signalr"], 4750],
  ["eventradio/sse", exports["./sse"], 3146],
  ["eventradio/phoenix", exports["./phoenix"], 4500],
  ["eventradio/pusher", exports["./pusher"], 3875],
  ["eventradio/server/sse", exports["./server/sse"], 3475],
  ["eventradio/poll", exports["./poll"], 2015],
  ["eventradio/query", exports["./query"], 2373],
  ["eventradio/store", exports["./store"], 1125],
  ["eventradio/tabs", exports["./tabs"], 17600],
  ["eventradio/react", exports["./react"], 1466],
  ["eventradio/solid", exports["./solid"], 1762],
  ["eventradio/svelte", exports["./svelte"], 2761],
  ["eventradio/vue", exports["./vue"], 1825],
  ["eventradio/resume", exports["./resume"], 952],
  ["eventradio/schema", exports["./schema"], 751],
  ["eventradio/push", exports["./push"], 989],
  ["eventradio/push/worker", exports["./push/worker"], 467],
  ["eventradio/testing", exports["./testing"], 4150],
  ["eventradio/testing/contract", exports["./testing/contract"], 10475],
] as const;
const combined = "createClient + webSocket";
const app = resolve(import.meta.dir, "../consumer.js");

async function measure(code: string, cli = false) {
  const build = await Bun.build({
    entrypoints: [cli ? resolve(import.meta.dir, "..", bin.eventradio) : app],
    files: { [app]: code },
    target: cli ? "node" : "browser",
    format: "esm",
    minify: true,
    external: Object.keys(peerDependencies),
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
  const size = await measure(code, name === "CLI");
  console.log(`${name}: ${size.minified} bytes minified, ${size.gzip} of ${budget} bytes gzip`);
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
// The executable runs at the top level, so measure it directly instead of re-exporting it.
await check("CLI", bin.eventradio, 20550);
const helperBudget = 1074;
const helpers = await measure(
  `export { fakeClock, testSource } from "${exports["./testing"].default}";`,
);
console.log(`fakeClock + testSource: ${helpers.gzip} of ${helperBudget} bytes gzip`);
if (helpers.gzip > helperBudget) throw new Error("Keep the adapter suite out of the test helpers.");
await check(
  combined,
  `export { createClient } from "${exports["."].default}";
export { webSocket } from "${exports["./websocket"].default}";`,
  10925,
);
