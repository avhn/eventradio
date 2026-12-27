// Run with `bun tests/devtools-browser.ts [screenshot directory]` and installed Chrome.
import { strict as assert } from "node:assert";
import { join } from "node:path";
import { chromium } from "playwright-core";

const bundle = await Bun.build({
  entrypoints: [join(import.meta.dir, "devtools-page.ts")],
  target: "browser",
});
if (!bundle.success) throw new AggregateError(bundle.logs);
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/page.js") return new Response(bundle.outputs[0]);
    if (path === "/onest.woff2")
      return new Response(Bun.file(join(import.meta.dir, "../site/onest-latin-600.woff2")));
    return new Response(
      `<!doctype html><style>
      @font-face {font-family:Onest;font-weight:600;src:url(/onest.woff2)}
      body {margin:0;color-scheme:light dark;background:light-dark(#f6f8f7,#0f1115)}
      li,button {display:none}
    </style><main></main><script type="module" src="/page.js"></script>`,
      {
        headers: { "Content-Type": "text/html" },
      },
    );
  },
});
try {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(6000);
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.route("**/*", (route) =>
      route.request().url().startsWith(server.url.href) ? route.continue() : route.abort(),
    );
    await page.goto(server.url.href);
    const list = page.getByRole("list", { name: "Decisions, newest first" });
    await list.waitFor();
    const total = await list.locator("li").count();
    assert(total > 300);
    assert(!(await list.textContent())?.includes("Private fixture"));
    for (const colorScheme of ["light", "dark"] as const) {
      await page.emulateMedia({ colorScheme });
      for (const width of [320, 360, 1100]) {
        await page.setViewportSize({ width, height: 860 });
        await page.evaluate(() => document.fonts.ready);
        for (const area of [page.locator("main"), page.locator("section"), list]) {
          assert(
            await area.evaluate((el) => el.scrollWidth <= el.clientWidth),
            `Overflow at ${width}px.`,
          );
        }
        if (Bun.argv[2] && width !== 320)
          await page.screenshot({ path: join(Bun.argv[2], `${width}-${colorScheme}.png`) });
      }
    }
    const source = page.getByRole("combobox", { name: "Source" });
    await source.focus();
    await page.keyboard.press("a");
    // On a Mac the letter opens a menu. Elsewhere it changes the value and Enter would open one.
    if (process.platform === "darwin") await page.keyboard.press("Enter");
    assert.equal(await source.inputValue(), "account");
    assert((await list.locator("li").count()) < total);
    await page.keyboard.press("Tab");
    assert(
      await page.getByRole("combobox", { name: "Code" }).evaluate((el) => el.matches(":focus")),
    );
    const saved = page.waitForEvent("download");
    await page.getByText("Save report").click();
    const download = await saved;
    assert.equal(download.suggestedFilename(), "eventradio.json");
    const report: unknown = await Bun.file(await download.path()).json();
    assert(report && typeof report === "object" && "rows" in report && Array.isArray(report.rows));
    assert.equal(report.rows.length, total);
    await page.evaluate(() => window.dispatchEvent(new Event("unmount")));
    assert.equal(await list.count(), 0);
    await page.emulateMedia({ colorScheme: "light" });
    await page.goto(`${server.url.href}?core`);
    await list.waitFor();
    assert.equal(await list.locator("li").count(), total);
    assert.equal(await list.evaluate((el) => getComputedStyle(el).colorScheme), "dark");
    const panel = await list.evaluateHandle((el) => (el.getRootNode() as ShadowRoot).host);
    await page.evaluate(() => window.dispatchEvent(new Event("unmount")));
    // Merely removing the shell would leave our panel attached to its detached pane.
    assert(await panel.evaluate((node) => node.parentNode === null));
    await panel.dispose();
    assert.deepEqual(errors, []);
    console.log(
      `Chrome ${browser.version()}: ${total} rows, both schemes, keyboard filters, JSON download and core mount/unmount.`,
    );
  } finally {
    await browser.close();
  }
} finally {
  await server.stop(true);
}
