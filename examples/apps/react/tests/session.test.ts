// The life of a session with the real client, over a real socket to the demo server.
import { afterEach, expect, test } from "bun:test";
import { demoWord, startServer } from "../server/app.js";
import { createLive, type Live } from "../src/live.js";
import { createSessions } from "../src/sessions.js";
import { gate, memoryStorage, until } from "./helper.js";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function setup() {
  const server = await startServer();
  cleanups.push(server.stop);
  const requests: string[] = [];
  const sessions = createSessions({
    base: server.url,
    storage: memoryStorage(),
    load(url, init) {
      requests.push(url.slice(server.url.length));
      return fetch(url, init);
    },
  });

  async function open(name: string) {
    await sessions.signIn(name, demoWord);
    const login = sessions.getSnapshot().login!;
    const grant = sessions.grant(login);
    const url = `${server.url.replace("http", "ws")}/live`;
    const live = createLive(login, grant, { url });
    cleanups.push(live.end);
    const demo = async (action: string) => {
      await grant.api(`/api/demo/${action}`, { method: "POST" });
    };
    return { login, grant, live, demo, ...watch(live, login.account.depot) };
  }
  return { sessions, requests, open };
}

function watch(live: Live, depot: string) {
  const budget = live.events.board.budget(depot);
  const changed: string[] = [];
  const amounts: number[] = [];
  live.events.board["order.changed"](depot).on(({ order }) => changed.push(order));
  budget.on(({ data }) => amounts.push(data.cents));
  const total = () => budget.value.getSnapshot()?.state;
  const current = (cents: number) =>
    until(
      () => total() === cents && budget.status.getSnapshot().freshness === "current",
      `a current budget of ${cents}, not ${total()}`,
    );
  return { budget, changed, amounts, current };
}

test("starts from a snapshot and follows changes", async () => {
  const { open } = await setup();
  const noor = await open("noor");
  await noor.current(24_000);
  await noor.demo("funds");
  await noor.current(29_000);
  await noor.demo("order");
  await until(() => noor.changed.length === 1, "the order event");
  expect(noor.changed[0]).toStartWith("N-");
});

test("renews an expired access token without bothering the user", async () => {
  const { open, sessions, requests } = await setup();
  const noor = await open("noor");
  await noor.current(24_000);
  await noor.demo("expire");
  await until(() => sessions.getSnapshot().login?.access !== noor.login.access, "a new token");
  await noor.demo("funds");
  await noor.current(29_000);
  expect(requests.filter((path) => path === "/api/refresh")).toHaveLength(1);
  expect(sessions.getSnapshot().ended).toBeNull();
});

test("stops for good when the server has ended the session", async () => {
  const { open, sessions } = await setup();
  const noor = await open("noor");
  await noor.current(24_000);
  await noor.demo("revoke");
  await until(() => noor.live.status.board.getSnapshot().phase === "refused", "a refusal");
  expect(sessions.getSnapshot()).toEqual({ login: null, ended: "expired" });
  expect(noor.grant.access()).toBeNull();
});

test("replays what was booked while the line was cut", async () => {
  const { open, requests } = await setup();
  const noor = await open("noor");
  await noor.current(24_000);
  await noor.grant.api("/api/demo/outage", {
    method: "POST",
    body: JSON.stringify({ ms: 700 }),
  });
  await until(() => noor.budget.status.getSnapshot().freshness === "stale", "a stale budget");
  await noor.current(26_500);
  // The missed booking arrived as a change, read from the history.
  expect(noor.amounts).toEqual([2500]);
  expect(requests.some((path) => path.startsWith("/history") && path.includes("after="))).toBe(
    true,
  );
});

test("nothing of one account reaches the next", async () => {
  const { open } = await setup();
  const noor = await open("noor");
  await noor.current(24_000);
  noor.live.end();
  const tomas = await open("tomas");
  await tomas.current(9_600);
  await tomas.demo("funds");
  await tomas.current(14_600);
  expect(noor.amounts).toEqual([]);
  // What the earlier sign-in was allowed to do ended with it.
  expect(noor.grant.access()).toBeNull();
  const late = await noor.grant.api("/api/orders").catch((error: Error) => error.message);
  expect(late).toBe("This sign-in is over.");
});

test("an account cannot listen to another depot", async () => {
  const { open } = await setup();
  const noor = await open("noor");
  const other = noor.live.events.board.budget("south");
  other.on(() => {});
  await until(() => other.status.getSnapshot().phase === "refused", "a refusal");
  expect(other.value.getSnapshot()).toBeUndefined();
});

// Two tabs of one browser: the same storage, and no storage event delivered yet.
async function tabsOfOneBrowser() {
  const server = await startServer();
  cleanups.push(server.stop);
  const storage = memoryStorage();
  const refreshes = gate("/api/refresh");
  const tab = () => createSessions({ base: server.url, storage, load: refreshes.load });
  const first = tab();
  await first.signIn("noor", demoWord);
  return { tab, first, refreshes };
}

test.each([
  ["signed out", null],
  ["switched to another account", "tomas"],
])("a late renewal does not undo that another tab %s", async (_, next) => {
  const { tab, first, refreshes } = await tabsOfOneBrowser();
  const second = tab();
  refreshes.hold();
  const renewing = first.grant(first.getSnapshot().login!).refresh();
  await until(() => refreshes.held.length === 1, "the renewal");
  if (next) await second.signIn(next, demoWord);
  else second.signOut();
  refreshes.open();
  expect(await renewing).toBeNull();
  for (const sessions of [first, second, tab()]) {
    sessions.sync();
    expect(sessions.getSnapshot().login?.account.id ?? null).toBe(next);
  }
});

test.each([
  ["in order", [0, 1]],
  ["in reverse order", [1, 0]],
])("two tabs renewing at once keep a usable token, replies %s", async (_, order) => {
  const { tab, first, refreshes } = await tabsOfOneBrowser();
  const both = [first, tab()].map((sessions) => sessions.grant(sessions.getSnapshot().login!));
  refreshes.hold();
  const renewing: Promise<string | null>[] = [];
  for (const [i, grant] of both.entries()) {
    renewing.push(grant.refresh());
    await until(() => refreshes.held.length === i + 1, "the renewal");
  }
  for (const i of order) {
    refreshes.held[i]!();
    await renewing[i];
  }
  const third = tab();
  const response = await third.grant(third.getSnapshot().login!).api("/api/orders");
  expect(response.status).toBe(200);
});
