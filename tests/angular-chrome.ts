import { VERSION } from "@angular/core";
import { chromium } from "playwright-core";

/** Hydrate the same server-rendered inbox in Chrome with and without a zone.
 * @example
 * await inChrome();
 */
export async function inChrome() {
  const needsZone = VERSION.major === "17";
  const server = Bun.spawnSync([
    process.execPath,
    ...(needsZone ? ["--preload", "zone.js/node"] : []),
    `${import.meta.dir}/angular-server.ts`,
  ]);
  if (!server.success)
    throw new Error(`Check the Angular server render. ${server.stderr.toString()}`);
  const html = server.stdout.toString();
  const file = `${import.meta.dir}/angular-chrome-page.js`;
  const bundle = await Bun.build({
    entrypoints: [file],
    target: "browser",
    files: {
      [file]: `
        import { hydrate } from "./angular-hydrate.js";
        const zoned = location.search === "?zoned";
        try {
          if (zoned) await import("zone.js");
          await hydrate(${JSON.stringify(html).replaceAll("<", "\\u003c")}, zoned);
          document.body.dataset.result = "ok";
        } catch (error) {
          document.body.dataset.result = error.stack || String(error);
        }
      `,
    },
  });
  if (!bundle.success || !bundle.outputs[0])
    throw new AggregateError(bundle.logs, "Check the Angular Chrome bundle.");
  const script = bundle.outputs[0];
  const host = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request) {
      if (new URL(request.url).pathname === "/test.js") return new Response(script);
      return new Response('<!doctype html><script type="module" src="/test.js"></script>', {
        headers: { "content-type": "text/html" },
      });
    },
  });
  try {
    const browser = await chromium.launch({ channel: "chrome" });
    try {
      for (const zoned of needsZone ? [true] : [false, true]) {
        const page = await browser.newPage();
        try {
          await page.goto(new URL(zoned ? "?zoned" : "", host.url).href);
          const result = await page.waitForFunction(() => document.body.dataset.result, null, {
            timeout: 10_000,
          });
          const message = await result.jsonValue();
          if (message !== "ok")
            throw new Error(`Check Angular hydration in Chrome (zoned: ${zoned}). ${message}`);
        } finally {
          await page.close();
        }
      }
      console.log(`Chrome ${browser.version()}: verified Angular inbox hydration.`);
    } finally {
      await browser.close();
    }
  } finally {
    await host.stop(true);
  }
}
