// Run the stream programs in a real browser: its own EventSource, page and fetch.
// Needs Google Chrome, or set CHROME to the path of a Chromium build.
import { isDeepStrictEqual } from "node:util";
import { chromium } from "playwright-core";
import { startServer } from "./server.ts";
import { screen } from "./shared/transcript.ts";

const programs = [
  "eventsource/before",
  "eventsource/step",
  "eventsource/after",
  "fetch-event-source/before",
  "fetch-event-source/step",
  "fetch-event-source/after",
];

const executablePath = process.env.CHROME;
const browser = await chromium.launch(executablePath ? { executablePath } : { channel: "chrome" });
try {
  for (const name of programs) {
    const built = await Bun.build({
      entrypoints: [`${import.meta.dir}/${name}.ts`],
      target: "browser",
      format: "esm",
    });
    const code = await built.outputs[0]!.text();
    const server = await startServer((path) => {
      if (path === "/program.js")
        return new Response(code, { headers: { "Content-Type": "text/javascript" } });
      if (path === "/")
        return new Response("<!doctype html><title>moving</title>", {
          headers: { "Content-Type": "text/html" },
        });
      return undefined;
    });
    const page = await browser.newPage();
    try {
      await page.goto(server.origin);
      // A string, so that this file needs no types of the page.
      await page.evaluate(`import("/program.js").then(({ start }) => {
        window.lines = [];
        // eventradio/sse takes absolute addresses only. EventSource and fetch also take "/events".
        start(location.origin + "/events", (line) => window.lines.push(line), "example-token");
      })`);
      await page.waitForFunction(`window.lines.length >= ${screen.length}`, null, {
        timeout: 10_000,
      });
      await page.waitForTimeout(100);
      const lines = await page.evaluate("window.lines");
      if (!isDeepStrictEqual(lines, screen))
        throw new Error(`${name} showed ${JSON.stringify(lines)}`);
      console.log(`${name}: same screen in ${browser.version()}`);
    } finally {
      await page.close();
      await server.close();
    }
  }
} finally {
  await browser.close();
}
