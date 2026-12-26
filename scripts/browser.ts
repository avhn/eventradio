// Run after site:build. Use installed Chrome, or pass --firefox or --webkit for CI.
import { readdir } from "node:fs/promises";
import { join } from "node:path";
import { chromium, firefox, webkit, type Browser, type Page } from "playwright-core";
import { homepage } from "../package.json";
import { serveSite } from "./serve.js";

const engine = [firefox, webkit].find((item) => Bun.argv.includes(`--${item.name()}`));
const root = join(import.meta.dir, "..");
const site = serveSite();
const errors: string[] = [];

function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

async function open(
  browser: Browser,
  colorScheme: "light" | "dark",
  width: number,
  javaScriptEnabled = true,
) {
  const page = await browser.newPage({
    javaScriptEnabled,
    colorScheme,
    reducedMotion: colorScheme === "dark" ? "reduce" : "no-preference",
    viewport: { width, height: 844 },
  });
  page.setDefaultTimeout(10000);
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  page.on("response", (response) => {
    if (response.status() >= 400) errors.push(`${response.status()} ${response.url()}`);
  });
  await page.route("**/*", (route) => {
    const url = route.request().url();
    if (url.startsWith(site.url)) return route.continue();
    errors.push(`Unexpected request: ${url}`);
    return route.abort();
  });
  await page.routeWebSocket(/.*/, (socket) => {
    errors.push(`Unexpected socket: ${socket.url()}`);
    return socket.close();
  });
  return page;
}

async function fits(page: Page, widths: number[], scripts = true) {
  for (const width of widths) {
    await page.setViewportSize({ width, height: 844 });
    // Firefox never settles a promise in a page without scripts.
    if (scripts) await page.evaluate(() => document.fonts.ready.then(() => undefined));
    const overflow = await page.evaluate(() => {
      const html = document.documentElement;
      return html.scrollWidth - html.clientWidth;
    });
    check(overflow === 0, `${page.url()} overflows by ${overflow}px at ${width}px.`);
  }
}

async function code(page: Page) {
  const tabs = page.getByRole("tablist", { name: "Demo code" }).getByRole("tab");
  const examples = [
    ["Source", "connect.ts"],
    ["Listen", "listen.ts"],
    ["React", "price.tsx"],
    ["Vue", "Price.vue"],
    ["Svelte", "Price.svelte"],
    ["Solid", "solid-price.tsx"],
    ["Angular", "angular-price.ts"],
  ] as const;
  const selected = () => page.getByRole("tab", { selected: true }).innerText();
  let requests = 0;
  const request = () => requests++;
  page.on("request", request);
  check((await selected()) === "React", "The code example did not start on React.");
  check((await tabs.count()) === examples.length, "The code chooser is missing a tab.");
  await fits(page, [320]);
  const inbox = page.getByRole("link", { name: "try the inbox setup" });
  check(
    (await inbox.getAttribute("href")) === "./recipes.html#framework-bindings",
    "The demo excerpts must link to the local inbox setup.",
  );
  const below = page.locator("#code > p");
  const top = () => below.evaluate((node) => node.getBoundingClientRect().top + window.scrollY);
  const initial = await top();
  await page.getByRole("tab", { name: "React", exact: true }).focus();
  await page.keyboard.press("Home");
  for (const [i, [name, file]] of examples.entries()) {
    if (i) await page.keyboard.press("ArrowRight");
    check((await selected()) === name, `Did not select ${name}.`);
    check(Math.abs((await top()) - initial) < 1, `Selecting ${name} moved the page.`);
    check(
      await tabs.nth(i).evaluate((tab) => tab === document.activeElement),
      `Focus missed ${file}.`,
    );
    const expected = await Bun.file(join(root, "site", file)).text();
    const panel = page.getByRole("tabpanel");
    check(
      (await panel.locator("code").textContent()) === expected,
      `${file} differs from the example source.`,
    );
    check(await panel.locator(".keyword").count(), `No colors in ${file}.`);
    await page.locator(".example button[data-copy]").click();
    check(
      (await page.locator("html").getAttribute("data-copied")) === expected,
      `Copy changed ${file}.`,
    );
    await tabs.nth(i).focus();
    const label = page.locator(".example button[data-copy]");
    check((await label.innerText()) === "Copied", `No answer after copying ${file}.`);
    await tabs.nth((i + 1) % examples.length).click();
    check((await label.innerText()) === "Copy", "The answer moved to another tab.");
    await tabs.nth(i).click();
  }
  await page.keyboard.press("ArrowRight");
  check(
    (await tabs.first().getAttribute("aria-selected")) === "true",
    "The last tab did not wrap.",
  );
  await page.keyboard.press("ArrowLeft");
  check((await selected()) === "Angular", "The first tab did not wrap backwards.");
  await page.keyboard.press("Home");
  await page.keyboard.press("End");
  check((await selected()) === "Angular", "End did not select the last tab.");
  await page.keyboard.press("Tab");
  await page.keyboard.press("Tab");
  check(
    await page.getByRole("tabpanel").evaluate((panel) => panel === document.activeElement),
    "The code panel was not reachable by keyboard.",
  );
  await fits(page, [1280]);
  const desktop = await top();
  await page.getByRole("tab", { name: "React", exact: true }).click();
  check(Math.abs((await top()) - desktop) < 1, "Switching code moved the desktop page.");
  check(requests === 0, "Switching code made a request.");
  page.off("request", request);
  await page.locator(".command button").click();
  check(
    (await page.locator("html").getAttribute("data-copied")) === "npm install eventradio",
    "Copy missed the install command.",
  );
}

// The page ships these three files as they are. They work without JavaScript.
async function serverSide(browser: Browser) {
  const page = await open(browser, "light", 390, false);
  await page.goto(site.url);
  const section = page.locator("#server");
  const names = ["events.ts", "hub.ts", "client.ts"];
  const blocks = section.locator("figure code");
  check((await blocks.count()) === names.length, "The server section is missing a file.");
  for (const [i, file] of names.entries()) {
    const expected = await Bun.file(join(root, "site", file)).text();
    check((await blocks.nth(i).textContent()) === expected, `${file} differs from its source.`);
  }
  check(
    (await section.getByRole("link", { name: "Read about the server" }).getAttribute("href")) ===
      "./server.html",
    "The server section must link to its document.",
  );
  async function places() {
    const figures = section.locator("figure");
    const [hub, client] = await Promise.all([
      figures.nth(1).boundingBox(),
      figures.nth(2).boundingBox(),
    ]);
    check(hub && client, "The server or the client is not visible.");
    return { hub, client };
  }
  await fits(page, [320, 390], false);
  const phone = await places();
  check(phone.client.y >= phone.hub.y + phone.hub.height, "A phone must stack the two files.");
  await fits(page, [920, 1280, 1920], false);
  const wide = await places();
  check(
    wide.client.y === wide.hub.y && wide.client.x > wide.hub.x + wide.hub.width,
    "A wide screen must show the server beside the client.",
  );
  await page.close();
}

// The server names are plain links, so they work without JavaScript.
async function protocols(browser: Browser) {
  const page = await open(browser, "light", 320, false);
  await page.goto(site.url);
  const list = page.locator("#features ul");
  for (const [name, anchor] of [
    ["GraphQL subscriptions", "graphql-subscriptions"],
    ["Phoenix channels and Supabase Realtime", "phoenix-channels-and-supabase-realtime"],
    ["Pusher, Laravel Reverb and Soketi", "pusher-laravel-reverb-and-soketi"],
    ["ASP.NET Core SignalR", "aspnet-core-signalr"],
  ] as const) {
    check(
      (await list.getByRole("link", { name, exact: true }).getAttribute("href")) ===
        `./protocols.html#${anchor}`,
      `The feature list must link ${name} to its section.`,
    );
  }
  await list.getByRole("link", { name: "ASP.NET Core SignalR" }).click();
  check(
    (await page.locator('aside a[aria-current="page"]').innerText()) === "Protocols",
    "The protocols page is missing from the documents.",
  );
  await fits(page, [320, 390, 1280, 1920], false);
  await page.close();
}

async function withoutScripts(browser: Browser) {
  const page = await open(browser, "dark", 320, false);
  await page.goto(site.url);
  const panel = page.getByRole("tabpanel");
  const react = await Bun.file(join(root, "site/price.tsx")).text();
  check(
    (await panel.locator("code").textContent()) === react,
    "React is missing without JavaScript.",
  );
  check(
    (await page.getByRole("tab").count()) === 0,
    "Inactive tabs are visible without JavaScript.",
  );
  await fits(page, [320, 390, 1280, 1920], false);
  await page.close();
}

async function demo(browser: Browser) {
  const page = await open(browser, "light", 390);
  await page.addInitScript(() => {
    // Reproduce the same prices and retry delays. A random walk can return to its starting price.
    let step = 0;
    Math.random = () => ((++step * 37) % 101) / 101;
    // Capture just what the example writes. No browser permissions or system clipboard needed.
    Object.defineProperty(navigator, "clipboard", {
      value: {
        writeText: (text: string) => {
          document.documentElement.dataset.copied = text;
          return Promise.resolve();
        },
      },
    });
  });
  const start = Date.now();
  await page.clock.install({ time: start });
  await page.clock.pauseAt(start + 10000);
  await page.goto(site.url);
  check(
    /revision [a-f0-9]{7,40}\b/.test(await page.locator("#numbers").innerText()),
    "The delivery time needs the revision that was measured.",
  );
  const button = (name: string) => page.getByRole("button", { name, exact: true });
  const heading = page.locator(".radio h2");
  const log = page.getByRole("status");
  const quotes = page.locator(".quotes strong");
  const prices = () => quotes.allTextContents().then((values) => values.join(","));
  const messages = page.locator(".messages");
  const counts = (listeners: number, connections: number) =>
    heading.filter({ hasText: `${listeners} listeners, ${connections} open connection` }).waitFor();
  async function current() {
    await counts(9, 2);
    await page.locator('.app [data-state="current"]').nth(4).waitFor();
    check(
      (await page.locator('.radio [data-state="open"]').count()) === 2,
      "One feed never opened.",
    );
  }
  async function stale(count: number, values: string) {
    await page
      .locator('.app [data-state="stale"]')
      .nth(count - 1)
      .waitFor();
    check((await prices()) === values, "A stale price changed or disappeared.");
  }
  await current();
  await fits(page, [320, 360, 390, 740, 741, 820, 1024, 1280, 1920, 2560, 390]);
  const background = () => page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  const light = await background();
  await button("Switch to dark mode").press("Enter");
  check((await background()) !== light, "The switch did not change the background.");
  await page.reload();
  await current();
  check((await background()) !== light, "The theme was lost on reload.");
  await button("Switch to light mode").click();
  check((await background()) === light, "Could not return to light mode.");
  const initial = await prices();
  const news = await messages.innerText();
  const last = await log.innerText();
  await page.clock.runFor(3900);
  check(
    (await prices()) !== initial && (await log.innerText()) === last,
    "Prices must move without making announcements.",
  );

  const before = await prices();
  await page.locator("#install a").focus();
  await page.keyboard.press("Tab");
  check(
    await page
      .getByRole("radio", { name: "Connections" })
      .evaluate((item) => item === document.activeElement),
    "The example chooser was not reachable by keyboard.",
  );
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await counts(9, 1);
  await stale(3, before);
  check(
    await button("Drop WebSocket").evaluate(
      (control) => control === document.activeElement && control.matches(":focus-visible"),
    ),
    "Dropped keyboard focus during the retry.",
  );
  const retry = page.locator('.radio [data-state="waiting"]');
  const countdown = await retry.innerText();
  check(/retry in [1-4]s/.test(countdown), `No retry time: ${countdown}`);
  await page.clock.runFor(1250);
  await stale(3, before);
  check(countdown !== (await retry.innerText()), "The retry did not count down.");
  check((await messages.innerText()) !== news, "The inbox stopped with prices.");
  check(
    (await page.locator('.app [data-state="current"]').count()) === 2,
    "Messages or notice went stale.",
  );
  await page.clock.runFor(4000);
  await current();
  await log.filter({ hasText: "current" }).waitFor();

  const previous = await prices();
  const activity = await messages.innerText();
  await button("Restart server").click();
  await counts(9, 0);
  await stale(5, previous);
  check((await messages.innerText()) === activity, "The restart erased activity.");
  check((await retry.count()) === 2, "Both connections should retry.");
  await page.clock.runFor(5100);
  await current();

  const old = await prices();
  await button("Expire token").click();
  await page.clock.runFor(100);
  await stale(3, old);
  await counts(9, 1);
  await log.filter({ hasText: "expired" }).waitFor();
  await page.clock.runFor(2600);
  await current();
  await page.locator(".log").filter({ hasText: "new token" }).waitFor();

  const frozen = await prices();
  await button("Pause tab").click();
  await counts(9, 0);
  await page.clock.runFor(12000);
  await stale(5, frozen);
  check(
    (await page.locator('[data-state="paused"]').count()) === 2,
    "The paused tab reopened a feed.",
  );
  await button("Resume tab").press("Space");
  await current();

  // A second press at the same place must undo the first one, not hit a different button.
  const place = await button("Add component").boundingBox();
  await button("Add component").click();
  await counts(10, 2);
  check(
    JSON.stringify(await button("Remove component").boundingBox()) === JSON.stringify(place),
    "The buttons moved under the pointer.",
  );
  await fits(page, [320, 820, 1280]);
  await page.clock.runFor(2200);
  check(
    (await quotes.count()) === 4 &&
      (await quotes.first().innerText()) === (await quotes.last().innerText()),
    "The extra component missed the shared value.",
  );
  check((await page.locator(".signal g path").count()) === 10, "The mast missed a listener.");
  await button("Remove component").click();
  await current();
  check((await quotes.count()) === 3, "The extra component stayed mounted.");

  // Switch once while the socket can still queue a price, then during token refresh.
  await button("Switch user").click();
  await current();
  await messages.filter({ hasText: "Bo" }).waitFor();
  await page.evaluate(() => {
    const demo = document.getElementById("demo")!;
    new MutationObserver(() => {
      if (/Ada|-1\.00|new token/.test(demo.textContent)) demo.dataset.leak = "true";
    }).observe(demo, { subtree: true, childList: true, characterData: true });
  });
  await page.clock.runFor(5500);
  check(
    !(await page.locator("#demo").getAttribute("data-leak")),
    "The old session reached the new one.",
  );
  check(
    !(await page.locator("#demo").innerText()).includes("Ada"),
    "Old activity survived the switch.",
  );
  await button("Expire token").click();
  await page.clock.runFor(100);
  await button("Switch user").click();
  await current();
  await page.clock.runFor(2500);
  await messages.filter({ hasText: "Ada" }).waitFor();
  check(
    !/Bo\b|new token/.test(await page.locator("#demo").innerText()),
    "An old token request survived the switch.",
  );
  const links = await examples(page);
  await code(page);
  await page.close();
  return links;
}

async function examples(page: Page) {
  let scripts = 0;
  page.on("response", (response) => {
    if (response.url().endsWith(".js")) scripts++;
  });
  const select = (name: string) => page.getByRole("radio", { name });
  const button = (name: string) => page.getByRole("button", { name, exact: true });
  async function opens(expected: number) {
    const totals = await page.locator(".link small").allTextContents();
    check(
      totals.length === 2 && totals.every((text) => text === `Opens: ${expected}`),
      `Expected ${expected} opens for both feeds, got ${totals.join(", ")}.`,
    );
  }
  const links: string[] = [];
  async function layout() {
    await fits(page, [320, 361, 390, 741, 1280, 1920, 390]);
    const docs = await page
      .locator("#demo a[href]")
      .evaluateAll((anchors) => anchors.map((link) => link.getAttribute("href")!));
    check(docs.length, "The example is missing its documentation link.");
    links.push(...docs);
  }
  await select("Connections").focus();
  await page.keyboard.press("ArrowRight");
  check(await select("Resume").isChecked(), "The arrow key did not select Resume.");
  await layout();
  await opens(1);
  await button("Send to background").click();
  await page.locator('.radio [data-state="paused"]').nth(1).waitFor();
  await page.clock.runFor(12000);
  check(
    (await page.locator('.app [data-state="stale"]').count()) === 5,
    "The background page kept live values.",
  );
  await button("Return to page").press("Space");
  await page.locator('.app [data-state="current"]').nth(4).waitFor();
  await opens(2);

  // Exercise the actual page lifecycle too, independently of the simulator buttons.
  const visibility = (value: "hidden" | "visible") =>
    page.evaluate((state) => {
      Object.defineProperty(document, "visibilityState", { value: state, configurable: true });
      document.dispatchEvent(new Event("visibilitychange"));
    }, value);
  await visibility("hidden");
  await page.locator('.radio [data-state="paused"]').nth(1).waitFor();
  await visibility("visible");
  await page.locator('.app [data-state="current"]').nth(4).waitFor();
  await opens(3);
  check(
    (await page.locator(".radio h2").innerText()).includes("9 listeners"),
    "Resume lost listeners.",
  );

  async function results(...expected: string[]) {
    const actual = await page.locator(".result dd").allTextContents();
    check(
      actual.join() === expected.join(),
      `Expected ${expected.join(", ")}, got ${actual.join(", ")}.`,
    );
  }
  await select("Push").check();
  await button("Send push twice").click();
  await results("2", "1");
  await page.getByRole("status").filter({ hasText: "D1" }).waitFor();
  await page.locator('.result [data-state="unknown"]').waitFor();
  await layout();
  await button("Send push twice").click();
  await results("4", "2");
  await page.getByRole("status").filter({ hasText: "D2" }).waitFor();

  const before = scripts;
  await select("Refetch").check();
  await page.getByRole("status").filter({ hasText: "first read" }).waitFor();
  check(scripts > before, "The refetch example was not loaded on demand.");
  await page.clock.runFor(1000);
  await results("0", "0");
  await button("Send 10 events").click();
  await results("10", "0");
  await page.clock.runFor(499);
  await results("10", "0");
  await page.clock.runFor(1);
  await results("10", "1");
  await page.getByRole("status").filter({ hasText: "10 orders" }).waitFor();
  await layout();
  await button("Send 10 events").click();
  await page.clock.runFor(300);
  await button("Send 10 events").click();
  await page.clock.runFor(200);
  await results("30", "2");
  await page.getByRole("status").filter({ hasText: "30 orders" }).waitFor();
  await button("Send 10 events").click();
  await select("Connections").check();
  await page.clock.runFor(1000);
  await page.locator('.app [data-state="current"]').nth(4).waitFor();
  check(
    (await page.locator(".radio h2").innerText()) === "9 listeners, 2 open connections",
    "Switching examples left extra subscriptions.",
  );

  const loaded = scripts;
  await select("Gaps").press("Space");
  check(await select("Gaps").isChecked(), "The space bar did not select Gaps.");
  const drop = button("Drop 3 messages");
  const counts = page.locator(".result");
  const panel = page.getByRole("region", { name: "eventradio retained history" });
  const decisions = panel.getByRole("list", { name: "Decisions, newest first" });
  // Let React replace the loading message before advancing the replay clock.
  await page.clock.runFor(500);
  await counts.locator('[data-state="current"]').waitFor();
  check(scripts > loaded, "The gap example was not loaded on demand.");
  await results("40", "40", "40");
  await drop.press("Enter");
  await counts.locator('[data-state="stale"]').waitFor();
  await results("44", "41", "40");
  await counts.filter({ hasText: "44 arrived after 40" }).waitFor();
  await counts.filter({ hasText: "requested orders 41 to 44" }).waitFor();
  await drop.press("Enter");
  await page.clock.runFor(500);
  await results("44", "41", "40");
  await decisions.filter({ hasText: "3 events are missing" }).waitFor();
  await decisions.filter({ hasText: "requested a replay" }).waitFor();
  check(!(await decisions.locator("code.accept").count()), "An order passed the gap.");
  await fits(page, [320]);
  for (const area of [panel, decisions]) {
    check(
      await area.evaluate((node) => node.scrollWidth <= node.clientWidth),
      "The embedded history overflows at 320px.",
    );
  }
  await page.clock.runFor(2000);
  await counts.locator('[data-state="current"]').waitFor();
  await results("44", "41", "44");
  await counts.filter({ hasText: "41, 42, 43, 44" }).waitFor();
  check((await decisions.locator("code.accept").count()) === 4, "Wrong delivery count.");
  check((await decisions.locator("code.duplicate").count()) === 1, "The overlap went unnoticed.");
  await layout();
  const scheme = () => panel.evaluate((node) => getComputedStyle(node).colorScheme);
  await button("Switch to dark mode").click();
  check((await scheme()) === "dark", "The panel ignored the dark theme.");
  await button("Switch to light mode").click();
  check((await scheme()) === "light", "The panel ignored the light theme.");

  await drop.click();
  await results("48", "42", "44");
  await page.clock.runFor(2000);
  await counts.filter({ hasText: "45, 46, 47, 48" }).waitFor();
  await results("48", "42", "48");

  // Leave during a request. A new example must not inherit its counter or history.
  await drop.click();
  await counts.locator('[data-state="stale"]').waitFor();
  const mount = await panel.evaluateHandle((node) => (node.getRootNode() as ShadowRoot).host);
  await select("Connections").check();
  await page.clock.runFor(2500);
  check(
    await mount.evaluate((node) => node.parentNode === null),
    "The panel stayed mounted after leaving the counter.",
  );
  await mount.dispose();
  await select("Gaps").check();
  await counts.locator('[data-state="current"]').waitFor();
  await results("40", "40", "40");
  await page.clock.runFor(500);
  await decisions.locator("code.current").waitFor();
  check(!(await decisions.locator("code.gap").count()), "The next counter kept an old gap.");
  await select("Connections").check();
  return links;
}

async function sharing(browser: Browser, missing?: "locks" | "BroadcastChannel") {
  const page = await open(browser, "light", 320);
  if (missing) {
    await page.addInitScript((feature) => {
      const host = feature === "locks" ? navigator : globalThis;
      Object.defineProperty(host, feature, { value: undefined });
    }, missing);
  }
  await page.goto(site.url);
  const section = page.locator("#sharing");
  const button = (name: string) => section.getByRole("button", { name, exact: true });
  const value = async (field: string, text: string) => {
    await page.waitForFunction(
      ([key, expected]) =>
        document.querySelector(`[data-sharing="${key}"]`)?.textContent === expected,
      [field, text],
    );
  };
  check(
    (await page.getByRole("radio").count()) === 5,
    "The live examples no longer fit five choices.",
  );
  await value("connections", "0");
  await section.locator("summary").press("Enter");
  await value("connections", "1");
  await value("first", "Ready");
  await button("Add second viewer").click();
  await value("second", "Ready");
  const openConnections = await section.locator('[data-sharing="connections"]').textContent();
  const expected = missing ? "2" : "1";
  check(
    openConnections === expected,
    `Two viewers opened ${openConnections} connections, expected ${expected} (${missing ?? "both APIs available"}).`,
  );
  await button("Send update").click();
  await value("first", "1");
  await value("second", "1");
  await fits(page, [320, 390, 1280, 1920]);
  await button("Remove second viewer").click();
  await value("second", "Not open");
  await value("connections", "1");
  await button("Send update").click();
  await value("first", "2");
  await value("second", "Not open");
  await button("Add second viewer").click();
  await value("second", "Ready");
  await value("connections", expected);
  await section.locator("summary").click();
  await value("connections", "0");
  await section.locator("summary").click();
  await value("first", "Ready");
  await value("second", "Not open");
  await value("connections", "1");
  await button("Send update").click();
  await value("first", "1");
  await page.close();
}

async function documents(browser: Browser, examples: string[]) {
  const page = await open(browser, "dark", 1280);
  const built = await readdir(join(root, "site/dist"));
  const files = built.filter((file) => file.endsWith(".html"));
  const targets = new Map<string, Set<string>>();
  const links = examples.map((href) => ({ from: "index.html", href }));
  for (const file of files) {
    await page.goto(site.url + file);
    await fits(page, [320, 390, 820, 1280, 2560]);
    if (file === "index.html") {
      await page.getByRole("button", { name: "Switch to light mode" }).waitFor();
      check(
        await page.evaluate(() => document.fonts.check("600 24px Onest")),
        "Onest did not load.",
      );
    } else if (file !== "404.html") {
      check((await page.locator("article h1").count()) === 1, `Missing title: ${file}`);
      check(await page.locator('aside a[aria-current="page"]').count(), `Missing menu: ${file}`);
      check(await page.locator(".contents a").count(), `Missing contents: ${file}`);
      await page.getByRole("link", { name: "Edit on GitHub" }).waitFor();
    }
    if (file === "api.html") {
      for (const [entry, name] of [
        ["ordered", "Replay"],
        ["testing", "replay"],
      ] as const) {
        const index = page.locator("article li").filter({ hasText: `eventradio/${entry}:` });
        const link = index.getByRole("link", { name, exact: true });
        const target = await link.evaluate((item) => {
          const heading = document.querySelector(item.getAttribute("href")!);
          let section = heading?.previousElementSibling;
          while (section && section.tagName !== "H2") section = section.previousElementSibling;
          return [
            heading?.querySelector("code")?.textContent,
            section?.querySelector("code")?.textContent,
          ];
        });
        check(
          target[0] === name && target[1] === `eventradio/${entry}`,
          `Wrong API target: ${entry}/${name}.`,
        );
      }
    }
    const ids = await page
      .locator("[id]")
      .evaluateAll((elements) => elements.map((item) => item.id));
    check(new Set(ids).size === ids.length, `Duplicate id: ${file}`);
    targets.set(file, new Set(ids));
    for (const href of await page
      .locator("a[href]")
      .evaluateAll((elements) => elements.map((link) => link.getAttribute("href")!))) {
      if (/^[a-z]+:/i.test(href)) continue;
      links.push({ from: file, href });
    }
  }
  const llms = await Bun.file(join(root, "site/dist/llms.txt")).text();
  for (const [, href = ""] of llms.matchAll(/\]\(([^)]+)\)/g)) {
    check(href.startsWith(homepage), `llms.txt: ${href} is not a page of this site.`);
    links.push({ from: "llms.txt", href: `./${href.slice(homepage.length)}` });
  }
  for (const { from, href } of links) {
    const url = new URL(href, site.url + from);
    const target = url.pathname.slice(new URL(site.url).pathname.length) || "index.html";
    check(url.href.startsWith(site.url) && built.includes(target), `${from}: no page for ${href}`);
    if (url.hash)
      check(
        targets.get(target)?.has(decodeURIComponent(url.hash.slice(1))),
        `${from}: no anchor for ${href}`,
      );
  }
  console.log(`${files.length} pages, ${links.length} local links and anchors.`);
  await page.close();
}

try {
  const browser = await (engine ? engine.launch() : chromium.launch({ channel: "chrome" }));
  try {
    await withoutScripts(browser);
    const links = await demo(browser);
    await sharing(browser);
    await sharing(browser, "locks");
    await sharing(browser, "BroadcastChannel");
    await serverSide(browser);
    await protocols(browser);
    await documents(browser, links);
    check(errors.length === 0, errors.join("\n"));
    console.log(
      `${engine?.name() ?? "Chrome"}: demo, keyboard, themes, layout and requests passed.`,
    );
  } finally {
    await browser.close();
  }
} finally {
  await site.stop();
}
