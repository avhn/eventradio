import { equal, ok } from "node:assert/strict";
import { createClient, latest, type Problem, type Stop } from "eventradio";
import { poll, type Answer } from "eventradio/poll";
import { push } from "eventradio/push";
import { createStream } from "eventradio/server/sse";
import { socketIO } from "eventradio/socket-io";
import { sse } from "eventradio/sse";
import { fromStore } from "eventradio/store";
import { tabs } from "eventradio/tabs";
import { fakeClock } from "eventradio/testing";
import { numberedAmount } from "../../examples/recipes/server-history.js";
import { Peer } from "../socket-io-peer.js";
import { soakLedger } from "./soak-ledger.js";
import { soakTabs } from "./soak-tabs.js";

async function settle() {
  for (let turn = 0; turn < 24; turn++) await Promise.resolve();
}

/** Exercise six simultaneous sources with repeatable actions and delayed replies.
 * @example
 * await faultRun(17, 3000);
 */
export async function faultRun(seed: number, steps: number) {
  let state = seed;
  function draw(limit: number) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return Math.floor((state / 2 ** 32) * limit);
  }
  const counts = {
    logins: 0,
    accepted: 0,
    dropped: 0,
    repeated: 0,
    replays: 0,
    snapshots: 0,
    pages: 0,
    expired: 0,
    failures: 0,
    lateReplies: 0,
    duringRead: 0,
    socketWaits: 0,
    duplicates: 0,
    resumed: 0,
    pollWaits: 0,
    streamWaits: 0,
    notes: 0,
    polls: 0,
    hints: 0,
    updates: 0,
    messages: 0,
    relayed: 0,
    outages: 0,
    pauses: 0,
    jumps: 0,
  };
  const browser = soakTabs();
  let step = 0;
  let late: Stop = () => {};
  let violation: string | undefined;
  // The library isolates listener exceptions. Record violations and assert outside delivery.
  function requireThat(condition: boolean, reason: string) {
    if (!condition) violation ??= reason;
  }
  async function login(user: number) {
    const clock = fakeClock([0.5], 100000);
    const ledger = soakLedger(user, clock, draw);
    const audience = `login_${user}`;
    const stream = createStream<{ note: number }>({
      clock,
      heartbeatMs: 1000,
      retryMs: 12,
      history: { epoch: user, count: 320, ageMs: 10000000 },
    });
    const peer = new Peer();
    peer.up();
    const shared = tabs(socketIO(peer, { message: Number }), { name: `chat:${audience}` });
    const readers = new Set<Stop>();
    const pushes = new Set<(raw: unknown) => void>();
    let active = true;
    let paused = false;
    let rollback = false;
    let serverDown = false;
    let streamAbort: AbortController | undefined;
    let pending: { signal: AbortSignal; reply: (answer: Answer<"price">) => void } | undefined;
    let revision = 0;
    let price = 0;
    let provenPrice = 0;
    let note = 0;
    let provenNote = 0;
    let expectedNote = 0;
    const nextMs = 37;
    let pollAt: number | undefined;
    let streamAt: number | undefined;
    const expectedHints: string[] = [];
    const messages: number[] = [];
    const relayed: number[] = [];
    const base = user * 1000;
    const policy = { retryMinMs: 10, retryMaxMs: 10 };
    function onError(problem: Problem) {
      if (problem.code === "recovery" && ledger.expectedFailure(problem.cause)) return;
      requireThat(["transport", "timeout", "loss"].includes(problem.code), problem.message);
    }
    const client = createClient(
      {
        account: ledger.account,
        shared,
        notices: sse(
          "https://example.org/feed",
          { note: latest((raw: unknown) => numberedAmount(JSON.parse(String(raw))).data) },
          {
            ...policy,
            async fetch(url, init) {
              const started = clock.now();
              await Promise.resolve();
              if (init.signal.aborted) return new Response(null, { status: 503 });
              requireThat(!streamAbort, "notices.note: Check overlapping readers.");
              if (streamAt !== undefined) {
                requireThat(
                  started >= streamAt,
                  `notices.note: Wait until ${streamAt}, now ${started}.`,
                );
                counts.streamWaits++;
                streamAt = undefined;
              }
              if (serverDown) {
                streamAt = clock.now() + 1000;
                return new Response(null, { status: 503, headers: { "Retry-After": "1" } });
              }
              counts.resumed += note - expectedNote;
              expectedNote = note;
              const controller = new AbortController();
              streamAbort = controller;
              init.signal.addEventListener(
                "abort",
                () => {
                  controller.abort();
                  if (streamAbort === controller) streamAbort = undefined;
                },
                { once: true },
              );
              return stream.respond(
                new Request(url, { headers: init.headers, signal: controller.signal }),
              );
            },
          },
        ),
        prices: poll(
          ({ signal }) => {
            requireThat(
              !pending || pending.signal.aborted,
              "prices.price: Check overlapping requests.",
            );
            if (pollAt !== undefined) {
              requireThat(clock.now() >= pollAt, "prices.price: Wait before polling again.");
              counts.pollWaits++;
              pollAt = undefined;
            }
            const answer = Promise.withResolvers<Answer<"price">>();
            pending = { signal, reply: answer.resolve };
            return answer.promise;
          },
          { price: latest(Number) },
          policy,
        ),
        alerts: push(
          (receive) => {
            requireThat(!pushes.size, "alerts.hint: Check duplicate listeners.");
            pushes.add(receive);
            return () => pushes.delete(receive);
          },
          { audience },
        ),
        book: fromStore(
          {
            getSnapshot: () => base + revision,
            on(_name: "change", read: Stop) {
              requireThat(!readers.size, "book.update: Check duplicate readers.");
              readers.add(read);
              return () => readers.delete(read);
            },
          },
          { events: ["change"], current: () => true },
        ),
      },
      { clock, onError },
    );
    const { account, notices, prices, alerts, book } = client.events;
    const channel = account.delta(ledger.key);
    function observe() {
      ledger.observe(
        channel.value.getSnapshot(),
        channel.status.getSnapshot().freshness === "current",
      );
    }
    function checkUser(value: number) {
      requireThat(active && value === user, `Login ${user}: Check late delivery of ${value}.`);
    }
    let other: ReturnType<typeof openTab> | undefined;
    function openTab() {
      const tab = createClient({ shared }, { clock, onError });
      tab.events.shared.message.on((value) => {
        requireThat(value === relayed.shift(), "shared.message: Check relay order.");
        requireThat(other === tab, "shared.message: Check delivery to a closed tab.");
        counts.relayed++;
      });
      return tab;
    }
    function reply(failure: boolean) {
      if (pending && !pending.signal.aborted) {
        pollAt = clock.now() + (failure ? 5 : nextMs);
        if (!failure) provenPrice = base + ++price;
      }
      pending?.reply(
        failure
          ? { failure: "retry" }
          : {
              nextMs,
              change: { event: "price", raw: pending.signal.aborted ? -1 : provenPrice },
            },
      );
      pending = undefined;
    }
    function hint(to: string) {
      const id = `${to}_${step}`;
      if (to === audience && !paused) expectedHints.push(id);
      for (const receive of pushes) {
        receive({ audience: to, id });
        if (to === audience && draw(2)) {
          counts.duplicates++;
          receive({ audience: to, id });
        }
      }
    }
    async function settleFeeds() {
      // A reconnect may queue more notes than a single round of microtasks can drain.
      let before;
      do {
        before = provenNote;
        await settle();
      } while (provenNote !== before && provenNote < base + expectedNote);
    }
    function check() {
      observe();
      ledger.check(channel.value.getSnapshot());
      equal(violation, undefined);
      equal(
        provenNote,
        expectedNote ? base + expectedNote : 0,
        "notices.note: Check missing notes.",
      );
      equal(expectedHints.length, 0, "alerts.hint: Check missing hints.");
      equal(messages.length, 0, "shared.message: Check missing messages.");
      equal(relayed.length, 0, "shared.message: Check missing relays.");
      ok(peer.listenersAny().length <= 1);
      if (prices.price.status.getSnapshot().freshness === "current")
        equal(prices.price.value.getSnapshot(), provenPrice);
      if (notices.note.status.getSnapshot().freshness === "current")
        equal(notices.note.value.getSnapshot(), provenNote);
      if (book.update.status.getSnapshot().freshness === "current")
        equal(book.update.value.getSnapshot(), base + revision);
    }
    try {
      channel.on((change) => {
        requireThat(active && !paused, "account.delta: Check delivery outside an active login.");
        ledger.accept(change);
      });
      channel.status.subscribe(observe);
      channel.value.subscribe(observe);
      notices.note.on((value) => {
        checkUser(Math.floor(value / 1000));
        requireThat(
          value === (provenNote || base) + 1 && value <= base + expectedNote,
          "notices.note: Check replay order.",
        );
        provenNote = value;
        counts.notes++;
      });
      prices.price.on((value) => {
        checkUser(Math.floor(value / 1000));
        requireThat(value === provenPrice, "prices.price: Check the request generation.");
        counts.polls++;
      });
      alerts.hint.on(({ id }) => {
        requireThat(
          active && id === expectedHints.shift(),
          "alerts.hint: Check the audience and duplicate IDs.",
        );
        counts.hints++;
      });
      book.update.on((value) => {
        checkUser(Math.floor(value / 1000));
        counts.updates++;
      });
      client.events.shared.message.on((value) => {
        requireThat(active && value === messages.shift(), "shared.message: Check message order.");
        counts.messages++;
      });
      await settle();
      late();
      ok(peer.listenersAny().length === 1);
      browser.checkOwner();
      const oldPush = [...pushes];
      const oldChat = peer.listenersAny().slice();
      const oldReaders = [...readers];
      const stopAt = Math.min(steps, step + 96 + draw(224));
      for (; step < stopAt; step++) {
        // Let actions observe the rollback, then restore the clock before another jump.
        const action = draw(24);
        if (rollback && action === 21) {
          clock.advance(500);
          await settle();
          rollback = false;
        }
        switch (action) {
          case 0:
          case 1:
          case 2:
          case 3:
            await ledger.publish("none");
            break;
          case 4:
            await ledger.publish("lose");
            break;
          case 5:
            await ledger.publish("repeat");
            break;
          case 6:
            ledger.breakLink();
            break;
          case 7:
            if (streamAbort) expectedNote++;
            stream.publish("note", base + ++note);
            break;
          case 8:
            serverDown = !serverDown;
            if (streamAbort) streamAt = clock.now() + 12;
            streamAbort?.abort();
            counts.outages++;
            break;
          case 9:
          case 10:
            reply(false);
            break;
          case 11:
            reply(true);
            break;
          case 12:
            hint(audience);
            break;
          case 13:
            hint(`login_${user - 1}`);
            break;
          case 14:
          case 15:
            revision++;
            for (const read of readers) read();
            break;
          case 16:
            peer.connected ? peer.down() : peer.up();
            break;
          case 17:
          case 18:
            if (peer.connected) {
              if (client.events.shared.message.status.getSnapshot().phase === "active")
                messages.push(step);
              if (other?.events.shared.message.status.getSnapshot().phase === "active")
                relayed.push(step);
              peer.incoming("message", step);
            }
            break;
          case 19:
            if (other) {
              other.end();
              other = undefined;
            } else other = openTab();
            break;
          case 20:
            paused = !paused;
            if (paused) {
              client.pause();
              counts.pauses++;
            } else client.resume();
            break;
          case 21:
            if (draw(2)) {
              clock.jump(15000);
              clock.advance(0);
            } else {
              clock.jump(-500);
              rollback = true;
            }
            counts.jumps++;
            break;
          default:
            clock.advance(50);
        }
        await settleFeeds();
        check();
      }
      // Force a new cut even if the very last publication was lost in transit.
      ledger.drain();
      if (rollback) clock.advance(500);
      client.pause();
      paused = false;
      serverDown = false;
      client.resume();
      // The first tick also releases any old history replies still in flight.
      for (let turn = 0; turn < 16; turn++) {
        clock.advance(500);
        await settleFeeds();
        if (
          channel.status.getSnapshot().freshness === "current" &&
          streamAbort &&
          expectedNote === note
        )
          break;
      }
      check();
      equal(channel.status.getSnapshot().freshness, "current");
      ok(streamAbort);
      equal(expectedNote, note);
      late = () => {
        for (const receive of oldPush) receive({ audience, id: "late" });
        for (const receive of oldChat) receive("message", user);
        for (const read of oldReaders) read();
        reply(false);
      };
    } finally {
      active = false;
      other?.end();
      client.end();
      await settle();
    }
    const totals = ledger.finish();
    for (const name of Object.keys(totals) as (keyof typeof totals)[]) counts[name] += totals[name];
    for (const feed of [
      channel,
      notices.note,
      prices.price,
      alerts.hint,
      book.update,
      client.events.shared.message,
    ])
      equal(feed.value.getSnapshot(), undefined);
    equal(streamAbort, undefined);
    ok(!pending || pending.signal.aborted);
    equal(pushes.size + readers.size + peer.listenersLeft().length, 0);
    equal(peer.starts + peer.closes, 0);
    equal(clock.pending(), 0);
    browser.check();
  }
  try {
    while (step < steps) await login(++counts.logins);
    late();
    await settle();
    equal(violation, undefined);
    return counts;
  } catch (cause) {
    throw new Error(
      `Fault run: Replay seed ${seed} through step ${step} (login ${counts.logins}).`,
      { cause },
    );
  } finally {
    browser.restore();
  }
}
