// Run with `bun tests/push-browser.ts` and installed Chrome. No push service or permission needed.
import { chromium } from "playwright-core";

async function bundle(name: string, source: string) {
  const file = `${import.meta.dir}/${name}.js`;
  const build = await Bun.build({
    entrypoints: [file],
    files: { [file]: source },
    target: "browser",
    format: "esm",
  });
  if (!build.success) throw new AggregateError(build.logs);
  return build.outputs[0]!;
}

// Use a real extendable event for waitUntil. The synthetic push supplies the browser's byte reader.
const worker = await bundle(
  "worker",
  `
  import { handlePush, forwardPush } from "eventradio/push/worker";
  self.onmessage = event => {
    const sender = event.source;
    const { data } = new PushEvent("push", { data: JSON.stringify(event.data) });
    handlePush({ data, waitUntil: task => event.waitUntil(task) }, async (hint, required) => {
      const sent = await forwardPush(self.clients, hint);
      sender.postMessage({ sent, required });
    });
  };
`,
);
const app = await bundle(
  "app",
  `
  import { createClient } from "eventradio";
  import { push, serviceWorker } from "eventradio/push";
  const workers = navigator.serviceWorker;
  if (!workers.controller) await workers.register("/worker.js", { type: "module" });
  const { active } = await workers.ready;
  const alerts = push(serviceWorker, { audience: "new" });
  const live = createClient({ alerts });
  const hints = [], sent = [];
  function finish() {
    if (!hints.length || sent.length !== 2) return;
    live.end();
    document.title = JSON.stringify([!!workers.controller, hints, sent]);
  }
  live.events.alerts.hint.on(hint => {
    hints.push(hint.id);
    finish();
  });
  workers.onmessage = event => {
    if (!event.data.required) return;
    sent.push(event.data.sent);
    if (sent.length === 1) active.postMessage({ audience: "new", id: "D7", title: "Activity" });
    finish();
  };
  active.postMessage({ audience: "old", id: "D6" });
`,
);
const host = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/worker.js") return new Response(worker);
    if (path === "/app.js") return new Response(app);
    return new Response('<script type="module" src="/app.js"></script>', {
      headers: { "Content-Type": "text/html" },
    });
  },
});
try {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    const tab = await browser.newPage();
    tab.on("pageerror", (error) => console.error(error));
    for (const controlled of [false, true]) {
      await tab.goto(host.url.href);
      await tab.waitForFunction(() => document.title !== "", undefined, { timeout: 10000 });
      const log = await tab.title();
      if (log !== JSON.stringify([controlled, ["D7"], [1, 1]]))
        throw new Error(`Unexpected push deliveries: ${log}`);
    }
    console.log("Chrome: only the current login received the hint on first visit and reload.");
  } finally {
    await browser.close();
  }
} finally {
  await host.stop(true);
}
