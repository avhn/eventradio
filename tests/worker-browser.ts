// Run `bun tests/worker-browser.ts` with Chrome installed. Use the page's task counter,
// not the time spent waiting for the server or the total CPU of the two threads.
import { chromium } from "playwright-core";

async function bundle(name: string, source?: string) {
  const file = `${import.meta.dir}/${name}`;
  const build = await Bun.build({
    entrypoints: [file],
    ...(source && { files: { [file]: source } }),
    target: "browser",
    format: "esm",
    minify: true,
  });
  if (!build.success) throw new AggregateError(build.logs);
  return build.outputs[0]!;
}

const shared = `
  import { latest } from "eventradio";
  import { webSocket } from "eventradio/websocket";
  const events = { trade: latest(raw => {
    if (raw.prices.length !== 100) throw new Error("market.trade: Send all 100 prices.");
    return raw.seq;
  }) };
  const limits = { count: 512, bytes: 2097152, ageMs: 5000 };
  const connect = token => webSocket(async () => ({
    url: "ws://" + location.host + "/feed", login: await token(),
  }), events, { limits });
`;
const worker = await bundle(
  "market.js",
  `
  import { serveWorker } from "eventradio/worker";
  ${shared}
  serveWorker({ market: connect });
`,
);
const checks = await bundle("worker-host.ts");
const verify = await bundle(
  "verify.js",
  `
  import { createClient } from "eventradio";
  import { fromWorker } from "eventradio/worker";
  const open = () => new Worker("/checks.js", { type: "module" });
  const checks = fromWorker(open, { frame: raw => raw, invalid: Number, ok: Number }, { decode: "worker" });
  window.finished = new Promise(resolve => {
    const frames = [];
    const errors = [];
    const live = createClient({ checks }, { onError(problem) {
      errors.push(problem.code + ":" + problem.event);
      if (problem.code !== "decode") finish(problem.message);
    } });
    function finish(message) {
      live.end();
      document.title = "finished";
      resolve(message);
    }
    const { frame, invalid, ok } = live.events.checks;
    frame.on(value => {
      frames.push(value);
      if (frames.length !== 2) return;
      if (frames[0] !== frames[1] || new Uint8Array(value).join() !== "1,2,3")
        return finish("checks.frame: The samples lost their shared buffer.");
      if (errors.join() !== "decode:invalid" || ok.value.getSnapshot() !== 1)
        return finish("checks.invalid: The decoder failure interrupted another channel.");
      finish("ok");
    });
    invalid.on(() => finish("checks.invalid: A failed check delivered a value."));
    ok.on(() => {});
  });
`,
);
const sharedPage = await bundle(
  "shared.js",
  `
  import { createClient } from "eventradio";
  import { tabs } from "eventradio/tabs";
  import { fromWorker } from "eventradio/worker";
  const routes = [];
  function open() {
    const worker = new Worker("/checks.js", { type: "module" });
    const post = worker.postMessage.bind(worker);
    worker.postMessage = message => {
      if (message[0] === "start") routes.push(...message[3].map(route => route.event));
      post(message);
    };
    return worker;
  }
  const checks = tabs(fromWorker(open, { frame: raw => raw }), { name: "checks:sample" });
  window.finished = new Promise(resolve => {
    const client = createClient({ checks }, { onError: problem => finish(problem.message) });
    function finish(result) {
      client.end();
      document.title = "finished";
      resolve(result);
    }
    const frame = client.events.checks.frame;
    frame.status.subscribe(() => {
      if (frame.status.getSnapshot().phase === "active" && routes.join() !== "frame")
        finish("checks.frame: Unexpected opening routes: " + routes.join());
    });
    frame.on(value => finish(new Uint8Array(value).join() === "1,2,3" ? "ok" : "Bad frame."));
  });
`,
);
const peers = await bundle(
  "peers.js",
  `
  import { createClient, keyed } from "eventradio";
  import { tabs } from "eventradio/tabs";
  import { fromWorker } from "eventradio/worker";
  window.finished = new Promise(resolve => {
    let first, next;
    let decoded = 0;
    function finish(result) {
      next?.end();
      first?.end();
      document.title = "finished";
      resolve(result);
    }
    try {
      const events = { quote: keyed(raw => { decoded++; return Number(raw) + 1; }) };
      const open = () => new Worker("/checks.js", { type: "module" });
      const feed = fromWorker(open, events, { decode: "worker", token: () => "3" });
      const market = tabs(feed, { name: "market:sample" });
      const connect = () => createClient({ market }, { onError: problem => finish(problem.message) });
      first = connect();
      first.events.market.quote("A").on(value => {
        next = connect();
        next.events.market.quote("B").on(other => {
          finish(value === 4 && other === 4 && decoded === 2 ? "ok" : "market.quote: Check each raw value once.");
        });
      });
    } catch (error) { finish(String(error)); }
  });
`,
);
const app = await bundle(
  "page.js",
  `
  import { createClient } from "eventradio";
  import { fromWorker } from "eventradio/worker";
  ${shared}
  const token = () => "sample";
  const market = location.search === "?worker"
    ? fromWorker(() => new Worker("/market.js", { type: "module" }), events, { limits, token, decode: "worker" })
    : connect(token);
  window.finished = new Promise(resolve => {
    function finish(result) {
      client.end();
      document.title = "finished";
      resolve(result);
    }
    const client = createClient({ market }, { onError: p => finish(p.message) });
    const trade = client.events.market.trade;
    let next = 0;
    trade.on(value => {
      if (value !== next++) return finish("market.trade: Check the delivery order.");
      if (!value) document.title = "ready";
      if (value === 5000) finish(trade.status.getSnapshot().freshness);
    });
  });
`,
);

const prices = Array.from({ length: 100 }, (_, i) => 12.25 + i / 100);
const frames = Array.from({ length: 5001 }, (_, seq) =>
  JSON.stringify({ event: "trade", data: { seq, prices } }),
);
let send: ((data: string) => void) | undefined;
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request, server) {
    const path = new URL(request.url).pathname;
    if (path === "/feed" && server.upgrade(request)) return;
    if (path === "/market.js") return new Response(worker);
    if (path === "/checks.js") return new Response(checks);
    if (path === "/verify.js") return new Response(verify);
    if (path === "/shared.js") return new Response(sharedPage);
    if (path === "/peers.js") return new Response(peers);
    if (path === "/page.js") return new Response(app);
    const script = ["/verify", "/shared", "/peers"].includes(path) ? path.slice(1) : "page";
    return new Response(`<script type="module" src="/${script}.js"></script>`, {
      headers: { "Content-Type": "text/html" },
    });
  },
  websocket: {
    message(socket, data) {
      if (data !== "sample") return socket.close();
      send = (frame) => {
        socket.send(frame);
      };
      socket.send('{"type":"ready"}');
      socket.send(frames[0]!);
    },
  },
});

try {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    console.log(
      `Chrome ${browser.version()}, 5000 JSON messages per second, ${frames[1]!.length} bytes for the first message.`,
    );
    const tab = await browser.newPage();
    tab.on("pageerror", (error) => console.error(error));
    const protocol = await tab.context().newCDPSession(tab);
    await protocol.send("Performance.enable");
    const taskTime = async () => {
      const { metrics } = await protocol.send("Performance.getMetrics");
      return metrics.find((metric) => metric.name === "TaskDuration")!.value * 1000;
    };
    const finished = () =>
      tab.evaluate(() => (window as Window & { finished?: Promise<string> }).finished);
    for (const name of ["shared", "peers", "verify"]) {
      await tab.goto(`${server.url.href}${name}`);
      await tab.waitForFunction(() => document.title === "finished", undefined, { timeout: 5000 });
      const checked = await finished();
      if (checked !== "ok") throw new Error(checked);
    }
    console.log("Opening routes, shared buffer and decoder failure isolation passed.");
    const results: Record<string, number[]> = { page: [], worker: [] };
    for (const mode of ["worker", "page", "page", "worker", "worker", "page"] as const) {
      await tab.goto(`${server.url.href}?${mode}`);
      await tab.waitForFunction(() => document.title !== "", undefined, { timeout: 10000 });
      if ((await tab.title()) !== "ready") throw new Error(await finished());
      const before = await taskTime();
      let next = 1;
      const start = performance.now();
      while (next <= 5000) {
        const through = Math.min(5000, Math.floor((performance.now() - start) * 5));
        while (next <= through) send!(frames[next++]!);
        if (next <= 5000) await Bun.sleep(4);
      }
      await tab.waitForFunction(() => document.title === "finished", undefined, { timeout: 5000 });
      const result = await finished();
      if (result !== "current")
        throw new Error(`market.trade: Check the final value and freshness (${String(result)}).`);
      const elapsed = performance.now() - start;
      const ms = (await taskTime()) - before;
      results[mode]!.push(ms);
      console.log(`${mode}: ${ms.toFixed(2)} ms in page tasks over ${elapsed.toFixed(1)} ms.`);
    }
    const median = (times: number[]) => times.sort((a, b) => a - b)[1]!;
    const direct = median(results.page!),
      moved = median(results.worker!);
    console.log(
      `Median page task time saved: ${(direct - moved).toFixed(2)} ms (${((1 - moved / direct) * 100).toFixed(1)}%).`,
    );
  } finally {
    await browser.close();
  }
} finally {
  await server.stop(true);
}
