import { afterEach, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { createElement } from "react";
import { Workspace } from "../client/workspace";
import type { Lifecycle } from "eventradio";
import type { Fetch } from "../client/live";
import { createSessions, type Session } from "../client/session";
import { describe } from "../client/status";
import { createApi } from "../server/api";
import { createDesk } from "../server/desk";

const stops: (() => unknown)[] = [];
afterEach(async () => {
  for (const stop of stops.splice(0).reverse()) await stop();
});

/** The real route logic on a free local port, and the real client against it. */
function start(options: { lifecycle?: Lifecycle; fetch?: Fetch } = {}) {
  let now = 1_800_000_000_000;
  const timers = new Set<{ due: number; run: () => void }>();
  const desk = createDesk({
    retryMs: 10,
    sessionMs: 60000,
    clock: {
      now: () => now,
      after(ms, run) {
        const timer = { due: now + ms, run };
        timers.add(timer);
        return () => void timers.delete(timer);
      },
    },
  });
  const server = Bun.serve({ port: 0, idleTimeout: 0, fetch: createApi(desk) });
  const sessions = createSessions({
    ...options,
    origin: `http://localhost:${server.port}`,
    retry: { retryMinMs: 10, retryMaxMs: 20 },
  });
  stops.push(
    () => server.stop(true),
    () => sessions.signOut(),
  );
  function advance(ms: number) {
    now += ms;
    for (const timer of timers)
      if (timer.due <= now) {
        timers.delete(timer);
        timer.run();
      }
  }
  return { desk, sessions, advance, timers };
}

async function until(check: () => unknown, what: string) {
  for (let i = 0; i < 600; i++) {
    if (check()) return;
    await Bun.sleep(5);
  }
  throw new Error(`Timed out waiting for ${what}.`);
}

function signedIn(session: Session) {
  if (session.phase !== "in" && session.phase !== "expired") throw new Error("Not signed in.");
  return session;
}

async function watch(app: ReturnType<typeof start>, user: "ada" | "bo" = "ada") {
  await app.sessions.signIn(user);
  const session = signedIn(app.sessions.getSnapshot());
  const channel = session.live.events.desk.inbox;
  const heard: string[] = [];
  channel.on(({ data }) => {
    if (data.kind === "message") heard.push(data.message.text);
  });
  const current = () => channel.status.getSnapshot().freshness === "current";
  await until(current, "the inbox");
  const texts = () =>
    channel.value
      .getSnapshot()
      ?.state.threads.flatMap((thread) => thread.messages.map((message) => message.text)) ?? [];
  const notice = () =>
    describe(session.live.status.desk.getSnapshot(), channel.status.getSnapshot(), {
      expired: app.sessions.getSnapshot().phase === "expired",
      loaded: !!channel.value.getSnapshot(),
    }).text;
  return { live: session.live, channel, heard, texts, current, notice };
}

test("sign-in loads the inbox and a reply arrives as a numbered change", async () => {
  const app = start();
  const ada = await watch(app);
  expect(ada.notice()).toBe("Up to date.");

  expect(await app.sessions.act("/api/reply", { threadId: "crane", text: "On my way" })).toBe(true);
  await until(() => ada.texts().includes("On my way"), "the reply");
  expect(ada.heard).toEqual(["On my way"]);
});

test("messages sent during a lost connection arrive once, in order", async () => {
  const app = start();
  const ada = await watch(app);

  app.desk.demo.drop(50);
  await until(() => !ada.current(), "the outage");
  app.desk.post("bo", "berth", "first");
  app.desk.post("bo", "berth", "second");
  expect(ada.texts()).not.toContain("first");
  app.advance(50);

  await until(() => ada.current() && ada.texts().includes("second"), "the recovery");
  expect(ada.heard).toEqual(["first", "second"]);
});

test("after a deploy the history is gone and the inbox is read again", async () => {
  const app = start();
  const ada = await watch(app);
  const before = ada.channel.value.getSnapshot()!.at;

  app.desk.demo.deploy();
  app.desk.post("bo", "berth", "after the deploy");

  await until(() => ada.current() && ada.texts().includes("after the deploy"), "the new inbox");
  expect(ada.channel.value.getSnapshot()!.at).not.toEqual(before);
  app.desk.post("bo", "berth", "and on");
  await until(() => ada.heard.includes("and on"), "live changes");
});

test("an expired login keeps the messages, says so and receives nothing more", async () => {
  const app = start();
  const ada = await watch(app);

  app.advance(60000);
  await until(() => app.sessions.getSnapshot().phase === "expired", "the expiry");

  app.desk.post("bo", "berth", "too late");
  await Bun.sleep(50);
  expect(ada.texts()).not.toContain("too late");
  expect(ada.texts()).toContain("The inspector arrives at nine.");
  expect(ada.notice()).toBe("Your sign-in expired. These messages may be out of date.");
  expect(ada.live.status.desk.getSnapshot().phase).toBe("paused");
  expect(await app.sessions.act("/api/reply", { threadId: "crane", text: "x" })).toBe(false);
});

test("a switch of the user ends the old client before the new one starts", async () => {
  const app = start();
  const ada = await watch(app, "ada");
  app.desk.post("ada", "crane", "from Ada");
  await until(() => ada.texts().includes("from Ada"), "Ada's copy");
  const heard = ada.heard.length;

  const bo = await watch(app, "bo");
  expect(ada.live.signal.aborted).toBe(true);
  expect(ada.channel.value.getSnapshot()).toBeUndefined();
  app.desk.post("ada", "crane", "for Bo only");
  await until(() => bo.texts().includes("for Bo only"), "Bo's copy");
  expect(ada.heard.length).toBe(heard);
});

test("a switch of the user ends the previous login on the server, and no other", async () => {
  const app = start();
  const otherTab = app.desk.login("ada");
  await app.sessions.signIn("ada");
  const ada = signedIn(app.sessions.getSnapshot()).login;

  await app.sessions.signIn("bo");

  await until(() => !app.desk.check(ada.token), "the end of Ada's login");
  expect(app.desk.check(signedIn(app.sessions.getSnapshot()).login.token)).toBeDefined();
  expect(app.desk.check(otherTab.token)).toBeDefined();
});

test("signing out forgets the messages and ends the login on the server", async () => {
  const app = start();
  const ada = await watch(app);
  const { login } = signedIn(app.sessions.getSnapshot());

  await app.sessions.signOut();

  expect(app.sessions.getSnapshot()).toEqual({ phase: "out", note: "You are signed out." });
  expect(ada.channel.value.getSnapshot()).toBeUndefined();
  expect(app.desk.check(login.token)).toBeUndefined();
  // Nothing of an ended login stays scheduled.
  expect(app.timers.size).toBe(0);
});

test("a paused client catches up when the page returns", async () => {
  let pause = () => {};
  let resume = () => {};
  const app = start({
    lifecycle(controls) {
      ({ pause, resume } = controls);
      return () => {};
    },
  });
  const ada = await watch(app);

  pause();
  expect(ada.notice()).toBe("Paused while the page was in the background.");
  app.desk.post("bo", "berth", "while away");
  resume();

  await until(() => ada.current() && ada.heard.includes("while away"), "the catch-up");
  expect(ada.heard).toEqual(["while away"]);
});

test("a sign-in answered late does not replace a newer one", async () => {
  let late = () => {};
  const app = start({
    async fetch(url, init) {
      const response = await fetch(url, init);
      // Hold back the answer for Ada until Bo is signed in.
      if (typeof init.body === "string" && init.body.includes("ada"))
        await new Promise<void>((done) => (late = done));
      return response;
    },
  });

  const first = app.sessions.signIn("ada");
  await Bun.sleep(20);
  await app.sessions.signIn("bo");
  late();
  await first;

  expect(signedIn(app.sessions.getSnapshot()).login.user).toBe("bo");
  // The login nobody will use is ended too, which leaves the timer of Bo's.
  await until(() => app.timers.size === 1, "the end of the unused login");
});

test("renewal keeps the expired workspace mounted, even if the first attempt fails", async () => {
  let fail = false;
  const app = start({
    fetch(url, init) {
      if (fail && url.endsWith("/login"))
        return Promise.resolve(new Response(null, { status: 503 }));
      return fetch(url, init);
    },
  });
  const ada = await watch(app);
  app.advance(60000);
  await until(() => app.sessions.getSnapshot().phase === "expired", "expiry");
  fail = true;
  const attempt = app.sessions.signIn("ada");
  expect(signedIn(app.sessions.getSnapshot()).renewing).toBe(true);
  await attempt;
  const failed = signedIn(app.sessions.getSnapshot());
  expect(failed.phase).toBe("expired");
  expect(failed.note).toContain("Sign-in failed");
  expect(ada.texts()).toContain("The inspector arrives at nine.");

  fail = false;
  const renewal = app.sessions.signIn("ada");
  expect(signedIn(app.sessions.getSnapshot()).login.user).toBe("ada");
  await renewal;
  expect(ada.live.signal.aborted).toBe(true);
  const current = signedIn(app.sessions.getSnapshot());
  expect(current.phase).toBe("in");
  expect(current.live).not.toBe(ada.live);
});

test("switching during renewal discards the expired workspace before the first await", async () => {
  const app = start();
  const ada = await watch(app);
  app.advance(60000);
  await until(() => app.sessions.getSnapshot().phase === "expired", "expiry");
  const renew = app.sessions.signIn("ada");
  expect(ada.live.signal.aborted).toBe(false);
  const switching = app.sessions.signIn("bo");
  expect(ada.live.signal.aborted).toBe(true);
  expect(app.sessions.getSnapshot().phase).toBe("signing-in");
  await Promise.all([renew, switching]);
  expect(signedIn(app.sessions.getSnapshot()).login.user).toBe("bo");
});

test("a login for the wrong person is never rendered", async () => {
  const app = start({
    fetch(url, init) {
      if (url.endsWith("/login"))
        return Promise.resolve(Response.json({ user: "bo", token: "wrong-user" }));
      return fetch(url, init);
    },
  });
  const seen: string[] = [];
  app.sessions.subscribe(() => seen.push(app.sessions.getSnapshot().phase));
  await app.sessions.signIn("ada");
  expect(seen).toEqual(["signing-in", "out"]);
});

test("a confirmed expiry does not wait for a dropped stream to reconnect", async () => {
  const app = start();
  const ada = await watch(app);
  app.desk.demo.drop();
  await until(() => !ada.current(), "the outage");
  await app.sessions.act("/api/demo", { action: "expire" });
  expect(app.sessions.getSnapshot().phase).toBe("expired");
});

test("the default reporter leaves network retries to the status and reports malformed data", async () => {
  const errors: unknown[] = [];
  const original = console.error;
  console.error = (message) => errors.push(message);
  stops.push(() => (console.error = original));
  let streams = 0;
  let snapshots = 0;
  const app = start({
    async fetch(url, init) {
      if (url.endsWith("/stream") && ++streams === 1) return new Response(null, { status: 503 });
      if (url.endsWith("/inbox")) {
        snapshots++;
        if (snapshots === 1) throw new TypeError("Offline");
        if (snapshots === 2) return new Response(null, { status: 503 });
        if (snapshots === 3) return Response.json({ broken: true });
      }
      return fetch(url, init);
    },
  });
  const ada = await watch(app);
  app.desk.demo.drop(50);
  await until(() => !ada.current(), "the outage");
  expect(errors).toHaveLength(1);
  expect(errors[0]).toContain("recovery");
});

test("leaving the page during sign-in cancels the pending login", async () => {
  const app = start();
  const pending = app.sessions.signIn("ada");
  await app.sessions.signOut();
  await pending;
  expect(app.sessions.getSnapshot().phase).toBe("out");
  await until(() => app.timers.size === 0, "the unused login to end");
});

test("a failed logout still clears local state and explains the server delay", async () => {
  const app = start({
    fetch(url, init) {
      if (url.endsWith("/logout")) return Promise.resolve(new Response(null, { status: 503 }));
      return fetch(url, init);
    },
  });
  const ada = await watch(app);
  await app.sessions.signOut();
  expect(ada.live.signal.aborted).toBe(true);
  expect(app.sessions.getSnapshot()).toMatchObject({
    phase: "out",
    note: "You are signed out here. The server will end the login when it expires.",
  });
});

test("a failed renewal is announced without replacing the expiry notice", async () => {
  const { sessions } = start();
  await sessions.signIn("ada");
  const session = signedIn(sessions.getSnapshot());
  const html = renderToStaticMarkup(
    createElement(Workspace, {
      sessions,
      session: { ...session, phase: "expired", note: "Sign-in failed. Try again in a moment." },
    }),
  );
  expect(html).toContain("Your sign-in expired.");
  expect(html).toContain("Sign-in failed.");
  expect(html).toContain('aria-label="New messages"');
});

test("an action cannot report success or expire the next login after a switch", async () => {
  let release = () => {};
  let signal: AbortSignal | null | undefined;
  const app = start({
    async fetch(url, init) {
      if (!url.endsWith("/demo")) return fetch(url, init);
      signal = init.signal;
      await new Promise<void>((done) => (release = done));
      return new Response(null, { status: 204 });
    },
  });
  await app.sessions.signIn("ada");
  const action = app.sessions.act("/api/demo", { action: "expire" });
  await app.sessions.signIn("bo");
  release();
  expect(await action).toBe(false);
  expect(signal?.aborted).toBe(true);
  expect(app.sessions.getSnapshot()).toMatchObject({ phase: "in", login: { user: "bo" } });
});

test("a failed demo action is retryable and does not expire the login", async () => {
  let fails = true;
  const app = start({
    fetch(url, init) {
      if (fails && url.endsWith("/demo"))
        return Promise.resolve(new Response(null, { status: 503 }));
      return fetch(url, init);
    },
  });
  await app.sessions.signIn("ada");
  expect(await app.sessions.act("/api/demo", { action: "expire" })).toBe(false);
  expect(app.sessions.getSnapshot().phase).toBe("in");
  fails = false;
  expect(await app.sessions.act("/api/demo", { action: "message" })).toBe(true);
});

test("a slow first snapshot is not described as a lost stream or a current inbox", async () => {
  const app = start({
    fetch(url, init) {
      if (url.endsWith("/inbox")) return Promise.resolve(new Response(null, { status: 503 }));
      return fetch(url, init);
    },
  });
  await app.sessions.signIn("ada");
  const { live } = signedIn(app.sessions.getSnapshot());
  const inbox = live.events.desk.inbox;
  inbox.on(() => {});
  await until(() => inbox.status.getSnapshot().phase === "recovering", "the first snapshot");
  const notice = () =>
    describe(live.status.desk.getSnapshot(), inbox.status.getSnapshot(), {
      expired: false,
      loaded: !!inbox.value.getSnapshot(),
    });
  expect(notice().text).toBe("Waiting for the inbox. Failed requests retry automatically.");
  app.desk.demo.drop();
  await until(() => live.status.desk.getSnapshot().phase === "waiting", "an outage");
  expect(notice().text).toBe("The server cannot be reached. Trying again.");
});
