import { afterEach, expect, spyOn, test } from "bun:test";
import type { Credentials } from "../src/api";
import { keptOrders } from "../src/wire";
import { harness, hold, memoryVault, until } from "./app";

let current: ReturnType<typeof harness> | undefined;
const start = (...args: Parameters<typeof harness>) => (current = harness(...args));
// Problems are expected here. The app reports them to the console.
const warn = spyOn(console, "warn").mockImplementation(() => {});
afterEach(async () => {
  await current?.stop();
  current = undefined;
  warn.mockClear();
});

type Session = Awaited<ReturnType<ReturnType<typeof harness>["signIn"]>>;

const orders = (session: Session) => session.orders.value.getSnapshot()?.state ?? [];
const phase = (session: Session) => session.live.status.market.getSnapshot().phase;
const currentOrders = (session: Session) =>
  session.orders.status.getSnapshot().freshness === "current";

test("signing in stores the sign-in and prices arrive for watched rows", async () => {
  const { signIn, server, vault } = start();
  const session = await signIn();
  expect(vault.saved?.account.id).toBe("ada");
  expect(session.instruments.get()).toHaveLength(480);

  const quote = session.live.events.market.quote("ALFD");
  const prices: number[] = [];
  const stop = quote.value.subscribe(() => prices.push(quote.value.getSnapshot()!));
  await until(() => quote.status.getSnapshot().phase === "active", "the quote");
  await server.advance();
  await until(() => prices.length, "a price");
  expect(quote.status.getSnapshot().freshness).toBe("current");
  stop();
});

test("an order is filled step by step and the user is told", async () => {
  const { signIn, server } = start();
  const session = await signIn();
  await until(() => currentOrders(session), "the order history");
  await session.place("ALFD", "buy", 8, "one");
  await until(() => orders(session).length === 1, "the order");
  await server.advance();
  await until(() => orders(session)[0]?.filled === 2, "the first fill");
  for (let i = 0; i < 3; i++) await server.advance();
  await until(() => orders(session)[0]?.filled === 8, "the full fill");
  expect(session.notice.get()).toBe("Buy 8 ALFD is filled.");
});

test("fills made while the connection was lost are there after it returns", async () => {
  const { signIn, server } = start();
  const session = await signIn();
  await until(() => currentOrders(session), "the order history");
  await session.place("ALFD", "sell", 4, "one");
  await until(() => orders(session).length === 1, "the order");

  await session.api.request("/demo/drop", { method: "POST" });
  await until(() => phase(session) !== "open", "the loss");
  expect(currentOrders(session)).toBe(false);
  await server.advance();
  await server.advance();
  await until(() => phase(session) === "open" && currentOrders(session), "recovery");
  expect(orders(session)[0]?.filled).toBe(2);
});

test("an expired access token is renewed without asking the user", async () => {
  const { signIn, controller, server } = start({ accessMs: 250 });
  const session = await signIn();
  const connected = session.live.status.market.getSnapshot().ready;
  await until(() => session.live.status.market.getSnapshot().ready > connected, "a new login");
  await until(() => phase(session) === "open", "the connection");
  await session.place("ALFD", "buy", 1, "one");
  await server.advance();
  await until(() => orders(session)[0]?.filled === 1, "the fill");
  expect(controller.state.get().session).toBe(session);
});

test("an ended sign-in returns to the form and leaves nothing on the device", async () => {
  const { signIn, controller, vault } = start();
  const session = await signIn();
  await session.api.request("/demo/end", { method: "POST" });
  await until(() => !controller.state.get().session, "the sign-in form");
  expect(controller.state.get().message).toBe(
    "Your sign-in has expired. Sign in again to continue.",
  );
  await until(() => vault.saved === null, "the cleared storage");
  expect(session.live.signal.aborted).toBe(true);
});

test("switching the user ends the first session before the second starts", async () => {
  const { signIn, controller, server, vault, notify, listeningForHints } = start();
  const ada = await signIn();
  await ada.place("ALFD", "buy", 4, "one");
  await ada.toggle("BRFD");
  const heard: unknown[] = [];
  ada.orders.on((change) => heard.push(change));
  const old = vault.saved!.refresh;

  controller.askSwitch();
  expect(controller.state.get().switching).toBe(true);
  const ben = await signIn("ben");
  expect(ada.live.signal.aborted).toBe(true);
  expect(listeningForHints()).toBe(1);
  await until(() => currentOrders(ben), "the order history");
  await server.advance();
  notify({ audience: ada.audience, id: "ada-1" });
  await Bun.sleep(30);
  expect(orders(ben)).toEqual([]);
  expect([...ben.watch.get()]).toEqual([]);
  expect(ben.notice.get()).toBe("");
  expect(heard).toEqual([]);
  const refused = await fetch(`${server.url}/refresh`, {
    method: "POST",
    body: JSON.stringify({ refresh: old }),
  });
  expect(refused.status).toBe(401);
});

test("signing out clears the device and ends the sign-in on the server", async () => {
  const { signIn, controller, server, vault } = start();
  const session = await signIn();
  const { refresh } = vault.saved!;
  await controller.signOut();
  expect(vault.saved).toBeNull();
  expect(session.live.signal.aborted).toBe(true);
  expect(controller.state.get()).toMatchObject({ session: null, message: "You signed out." });
  const refused = await fetch(`${server.url}/refresh`, {
    method: "POST",
    body: JSON.stringify({ refresh }),
  });
  expect(refused.status).toBe(401);
});

test("going to the background pauses, and returning reconnects and catches up", async () => {
  const { signIn, server, app } = start();
  const session = await signIn();
  await until(() => currentOrders(session), "the order history");
  await session.place("ALFD", "buy", 4, "one");
  await until(() => orders(session).length === 1, "the order");

  app.to("background");
  expect(phase(session)).toBe("paused");
  expect(currentOrders(session)).toBe(false);
  await server.advance();
  await Bun.sleep(30);
  expect(orders(session)[0]?.filled).toBe(0);

  app.to("active");
  await until(() => phase(session) === "open" && currentOrders(session), "the return");
  expect(orders(session)[0]?.filled).toBe(1);
});

test("a restart restores the sign-in from the device", async () => {
  const vault = memoryVault();
  const first = start({}, vault);
  await first.signIn();
  first.session().end();
  first.controller.state.set({ ...first.controller.state.get(), session: null });

  // The same server, a new app.
  const again = first.controller;
  await again.start();
  const restored = again.state.get().session!;
  await until(() => phase(restored) === "open", "the connection");
  expect(restored.account.name).toBe("Ada Brandt");
});

test("a push hint is checked with the server, and only for this sign-in", async () => {
  const { signIn, notify, server } = start();
  const session = await signIn();
  await session.place("ALFD", "buy", 4, "one");
  await server.advance();
  session.notice.set("");

  notify({ audience: "another-sign-in", id: "ada-1" });
  await Bun.sleep(30);
  expect(session.notice.get()).toBe("");
  notify({ audience: session.audience, id: "ada-1" });
  await until(() => session.notice.get(), "the checked order");
  expect(session.notice.get()).toBe("Buy 4 ALFD: 1 of 4 filled.");
});

test("each account keeps its own watch list", async () => {
  const { signIn, controller } = start();
  const ada = await signIn();
  await ada.toggle("BRFD");
  await controller.signOut();
  const later = await signIn();
  await until(() => later.watch.get().size, "the watch list");
  expect([...later.watch.get()]).toEqual(["BRFD"]);
});

test("a wrong password and an unreachable server say what to do", async () => {
  const { controller, server } = start();
  await controller.signIn("ada", "wrong");
  expect(controller.state.get().message).toBe("The name or password is not right.");
  await server.stop();
  await controller.signIn("ada", "demo");
  expect(controller.state.get().message).toBe(
    "The server cannot be reached. Check the connection and try again.",
  );
  expect(controller.state.get().session).toBeNull();
});

test("a switch cannot be cancelled halfway, while the new sign-in is being stored", async () => {
  const { signIn, controller, vault, session } = start();
  await signIn();
  const writing = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const save = vault.save;
  Object.assign(vault, {
    save: async (credentials: Credentials) => {
      writing.resolve();
      await release.promise;
      await save(credentials);
    },
  });
  controller.askSwitch();
  const switching = controller.signIn("ben", "demo");
  await writing.promise;
  controller.cancelSwitch();
  release.resolve();
  await switching;
  // What is shown and what the next start loads are the same user, and the session is alive.
  expect(session().account.id).toBe("ben");
  expect(vault.saved?.account.id).toBe("ben");
  await until(() => phase(session()) === "open", "the connection");
});

test("a failed save of the watch list does not undo a newer choice", async () => {
  const { signIn, server } = start();
  const session = await signIn();
  const write = hold(`${server.url}/watch`, "PUT", "request", () => {
    return new Response(null, { status: 503 });
  });
  try {
    const added = session.toggle("BRFD");
    await write.reached;
    const removed = session.toggle("BRFD");
    write.release();
    await Promise.all([added, removed]);
    expect([...session.watch.get()]).toEqual([]);
    expect(await session.api.json("/watch")).toEqual([]);
  } finally {
    write.restore();
  }
});

test("when the latest save fails, the list shows what the server has", async () => {
  const { signIn, server } = start();
  const session = await signIn();
  await session.toggle("ALFD");
  await server.stop();
  await Promise.all([session.toggle("BRFD"), session.toggle("ALFD")]);
  expect([...session.watch.get()]).toEqual(["ALFD"]);
  expect(session.notice.get()).toContain("was not saved");
});

test("a late answer to an order does not replace the news that it is filled", async () => {
  const { signIn, server } = start();
  const session = await signIn();
  await until(() => currentOrders(session), "the order history");
  const answer = hold(`${server.url}/orders`, "POST", "answer");
  try {
    const placed = session.place("ALFD", "buy", 1, "one");
    await answer.reached;
    await server.advance();
    await until(() => session.notice.get() === "Buy 1 ALFD is filled.", "the fill");
    answer.release();
    await placed;
    expect(session.notice.get()).toBe("Buy 1 ALFD is filled.");
  } finally {
    answer.restore();
  }
});

test("a late answer to a push hint does not replace newer news", async () => {
  const { signIn, server, notify } = start();
  const session = await signIn();
  await until(() => currentOrders(session), "the order history");
  await session.place("ALFD", "buy", 1, "one");
  await until(() => orders(session).length === 1, "the order");
  const answer = hold(`${server.url}/orders/ada-1`, "GET", "answer");
  try {
    notify({ audience: session.audience, id: "ada-1" });
    await answer.reached;
    await server.advance();
    await until(() => session.notice.get() === "Buy 1 ALFD is filled.", "the fill");
    session.notice.set("");
    answer.release();
    await until(() => session.notice.get(), "the checked order");
    expect(session.notice.get()).toBe("Buy 1 ALFD is filled.");
  } finally {
    answer.restore();
  }
});

test("a retry stays one order after it has left the recent list", async () => {
  const { signIn } = start();
  const session = await signIn();
  const place = async (ref: string) => {
    const body = JSON.stringify({ symbol: "ALFD", side: "buy", quantity: 1, ref });
    return (await session.api.json("/orders", { method: "POST", body })) as { id: string };
  };
  const first = await place("first");
  for (let i = 0; i < keptOrders; i++) await place(`later-${i}`);
  expect((await place("first")).id).toBe(first.id);
  expect((await place("another")).id).toBe(`ada-${keptOrders + 2}`);
});
