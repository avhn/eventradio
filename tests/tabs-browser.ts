// Run with `bun tests/tabs-browser.ts`. Use installed Chrome and the Playwright Firefox and WebKit builds.
import { chromium, firefox, webkit, type Page } from "playwright-core";

const file = `${import.meta.dir}/tabs-page.js`;
const build = await Bun.build({
  entrypoints: [file],
  files: {
    [file]: `
    import { sharedPrices } from "../examples/recipes/tabs.js";
    let live;
    function login(account) {
      live = sharedPrices(live, account, "ws://" + location.host + "/prices");
      document.title = "";
      const quote = live.events.market.quote("NOVA");
      quote.status.subscribe(() => {
        const { phase, freshness } = quote.status.getSnapshot();
        document.body.dataset.state = phase + ":" + freshness;
      });
      quote.on(value => { document.title += String(value) + ","; });
    }
    import { createClient, keyed, latest, source } from "eventradio";
    import { tabs } from "eventradio/tabs";
    const key = location.search.slice(1);
    if (key) {
      const feed = source({ owner: "owned", create: () => attempt => ({
        start() {
          window.addEventListener("grant", () => attempt.ready(sink => {
            sink.joined();
            sink.receive(sink.key === "A" ? 42 : 50);
            return () => {};
          }));
        },
        stop() {}
      }) }, { quote: keyed(latest(Number)) });
      const clock = {
        random: () => key === "owner" ? 0.25 : 0.75,
        now: () => 0,
        after(ms, fn) { const task = setTimeout(fn, ms); return () => clearTimeout(task); }
      };
      const channel = new BroadcastChannel("eventradio:tabs:2:delayed:account-42");
      channel.onmessage = ({ data }) => {
        if (data.kind === "leader") document.body.dataset.ready = "yes";
        if (data.body?.[0] === "start") document.body.dataset.requests = (document.body.dataset.requests || "") + data.body[3][0].key;
      };
      live = createClient({ market: tabs(feed, { name: "delayed:account-42" }) }, { clock });
      live.events.market.quote(key).on(value => { document.title += value + ","; });
    } else {
      login("account-42");
      window.addEventListener("login", event => login(event.detail));
    }
  `,
  },
  target: "browser",
});
if (!build.success) throw new AggregateError(build.logs);

async function wait(page: Page, state: string, log: string) {
  await page.waitForFunction(
    ([expected, events]) => document.body.dataset.state === expected && document.title === events,
    [state, log],
    { timeout: 15000, polling: 50 },
  );
}

const engines = Bun.argv.includes("--chrome") ? [chromium] : [chromium, firefox, webkit];
for (const engine of engines) {
  let opens = 0,
    joins = 0;
  let send: (value: number | string) => void = () => {
    throw new Error("market.quote: Wait for a join before publishing.");
  };
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, server) {
      const path = new URL(request.url).pathname;
      if (path === "/prices" && server.upgrade(request)) return;
      if (path === "/app.js") return new Response(build.outputs[0]);
      if (path === "/idle")
        return new Response("<body></body>", { headers: { "Content-Type": "text/html" } });
      return new Response('<body><script type="module" src="/app.js"></script></body>', {
        headers: { "Content-Type": "text/html" },
      });
    },
    websocket: {
      open() {
        opens++;
      },
      message(socket, message) {
        const { join, key, id } = JSON.parse(String(message)) as Record<string, unknown>;
        if (join !== "quote" || key !== "NOVA" || !Number.isSafeInteger(id)) return;
        joins++;
        socket.send(JSON.stringify({ type: "joined", id }));
        send = (data) => {
          socket.send(JSON.stringify({ event: join, key, data }));
        };
      },
    },
  });
  try {
    const browser = await engine.launch(engine === chromium ? { channel: "chrome" } : {});
    try {
      const context = await browser.newContext();
      const errors: string[] = [];
      async function open() {
        const page = await context.newPage();
        page.on("pageerror", (error) => errors.push(error.message));
        page.on("console", (message) => {
          if (
            message.type() === "error" &&
            !message.text().startsWith("market.quote reported decode.")
          )
            errors.push(message.text());
        });
        await page.goto(server.url.href);
        await wait(page, "active:unknown", "");
        return page;
      }
      async function login(page: Page, account: string) {
        await page.evaluate(
          (detail) => window.dispatchEvent(new CustomEvent("login", { detail })),
          account,
        );
        await wait(page, "active:unknown", "");
      }
      // A suspended document may hold a real Web Lock without processing a single message.
      const idle = await context.newPage();
      await idle.goto(`${server.url.href}idle`);
      await idle.evaluate(
        () =>
          new Promise<void>((resolve, reject) => {
            void navigator.locks
              .request("eventradio:tabs:2:prices:account-42", () => {
                resolve();
                return new Promise<void>(() => {});
              })
              .catch((error: DOMException) => {
                document.title = error.name;
                reject(error);
              });
          }),
      );
      const a = await open();
      await idle.waitForFunction(() => document.title === "AbortError", undefined, {
        timeout: 3000,
      });
      await idle.close();
      const b = await open(),
        c = await open();
      function check(expected: number) {
        if (opens !== expected || joins !== expected || errors.length)
          throw new Error(
            `${engine.name()} market.quote: Check ${opens} connections, ${joins} joins and ${errors.join(", ")}.`,
          );
      }
      check(1);
      send(42);
      await Promise.all([a, b, c].map((page) => wait(page, "active:current", "42,")));
      // Replay the page cache signals separately. A page can still be frozen on return.
      await b.evaluate(() => {
        window.dispatchEvent(new Event("pagehide"));
        document.dispatchEvent(new Event("freeze"));
        window.dispatchEvent(new Event("pageshow"));
      });
      await wait(b, "waiting:stale", "42,");
      const original = send;
      await login(c, "account-81");
      check(2);
      original(43);
      send(81);
      await Promise.all([
        wait(a, "active:current", "42,43,"),
        wait(b, "waiting:stale", "42,"),
        wait(c, "active:current", "81,"),
      ]);
      await b.evaluate(() => document.dispatchEvent(new Event("resume")));
      await wait(b, "active:stale", "42,");
      await login(c, "account-42");
      check(2);
      original(44);
      await Promise.all([wait(b, "active:current", "42,44,"), wait(c, "active:current", "44,")]);
      await a.close();
      await Promise.all([wait(b, "active:stale", "42,44,"), wait(c, "active:stale", "44,")]);
      check(3);
      send(45);
      await Promise.all([
        wait(b, "active:current", "42,44,45,"),
        wait(c, "active:current", "44,45,"),
      ]);
      check(3);
      send("not-a-price");
      await Promise.all([wait(b, "active:stale", "42,44,45,"), wait(c, "active:stale", "44,45,")]);
      if (errors.length) throw new Error(errors.join(", "));
      await b.close();
      await c.close();
      // Two independent realms can have the very same clock draws and local serial.
      const owner = await context.newPage();
      await owner.goto(`${server.url.href}?owner`);
      await owner.waitForFunction(() => document.body.dataset.ready === "yes");
      const first = await context.newPage();
      await first.goto(`${server.url.href}?A`);
      await owner.waitForFunction(() => document.body.dataset.requests === "A");
      const second = await context.newPage();
      await second.goto(`${server.url.href}?B`);
      await owner.waitForFunction(() => document.body.dataset.requests === "AB");
      await owner.evaluate(() => window.dispatchEvent(new Event("grant")));
      for (const page of [first, second]) await page.waitForFunction(() => document.title !== "");
      const values = await Promise.all([first.title(), second.title()]);
      if (values[0] !== "42," || values[1] !== "50,")
        throw new Error(
          `${engine.name()} market.quote: Check which tab received ${values.join(" ")}.`,
        );
      await context.close();
      console.log(
        `${engine === chromium ? "Chrome" : engine.name()} ${browser.version()}: three tabs, one socket per login, one takeover.`,
      );
    } finally {
      await browser.close();
    }
  } finally {
    await server.stop(true);
  }
}
