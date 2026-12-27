import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { EventSource } from "eventsource";
import { startServer } from "./server.ts";
import { answer, screen } from "./shared/transcript.ts";
import * as sseAfter from "./eventsource/after.ts";
import * as sseBefore from "./eventsource/before.ts";
import * as sseStep from "./eventsource/step.ts";
import * as fesAfter from "./fetch-event-source/after.ts";
import * as fesBefore from "./fetch-event-source/before.ts";
import * as onceAfter from "./fetch-event-source/once-after.ts";
import * as onceBefore from "./fetch-event-source/once-before.ts";
import * as fesStep from "./fetch-event-source/step.ts";
import * as homeAfter from "./home-made/after.ts";
import * as homeBefore from "./home-made/before.ts";
import * as homeStep from "./home-made/step.ts";
import * as partyAfter from "./reconnecting-websocket/party-after.ts";
import * as partyOld from "./reconnecting-websocket/party-before.ts";
import * as partyStep from "./reconnecting-websocket/party-step.ts";
import * as rwsAfter from "./reconnecting-websocket/after.ts";
import * as partyBefore from "./reconnecting-websocket/before-partysocket.ts";
import * as rwsBefore from "./reconnecting-websocket/before.ts";
import * as rwsStep from "./reconnecting-websocket/step.ts";
import * as ioAfter from "./socket-io/after.ts";
import * as ioBefore from "./socket-io/before.ts";
import * as ioStep from "./socket-io/step.ts";

type Server = Awaited<ReturnType<typeof startServer>>;
type Program = {
  stop: () => void;
  seen?: (id: number) => unknown;
};

async function until(done: () => boolean, what: () => unknown) {
  const end = Date.now() + 4000;
  while (!done()) {
    if (Date.now() > end) throw new Error(`Gave up waiting: ${JSON.stringify(what())}`);
    await Bun.sleep(5);
  }
}

// Play the recorded session to one program and return what its user saw and its server got.
async function session(run: (server: Server, show: (line: string) => void) => Program) {
  const server = await startServer();
  const lines: string[] = [];
  const program = run(server, (line) => lines.push(line));
  try {
    // A command given before the connection is open must not be lost.
    void program.seen?.(1);
    await until(
      () => lines.length >= screen.length,
      () => lines,
    );
    if (program.seen) {
      void program.seen(3);
      await until(
        () => JSON.stringify(server.received.commands).includes("3"),
        () => server.received.commands,
      );
    }
    // Nothing may arrive twice.
    await Bun.sleep(100);
    return { lines, received: server.received };
  } finally {
    program.stop();
    await server.close();
  }
}

describe("socket.io-client", () => {
  const programs = { before: ioBefore, step: ioStep, after: ioAfter };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      const { lines, received } = await session((server, show) => program.start(server.io, show));
      expect(lines).toEqual([...screen]);
      expect(received.commands).toEqual([{ seen: 1 }, { seen: 3 }]);
    });
});

describe("reconnecting-websocket and partysocket", () => {
  const programs = {
    before: rwsBefore,
    "before on partysocket": partyBefore,
    step: rwsStep,
    after: rwsAfter,
  };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      const { lines, received } = await session((server, show) =>
        program.start(`${server.ws}/ws`, show),
      );
      expect(lines).toEqual([...screen]);
      expect(received.commands).toEqual([{ seen: 1 }, { seen: 3 }]);
    });
});

describe("a PartySocket room", () => {
  const programs = { before: partyOld, step: partyStep, after: partyAfter };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      let attempts = 0;
      const { lines, received } = await session((server, show) =>
        program.start(new URL(server.ws).host, show, () => `attempt-${++attempts}`),
      );
      expect(lines).toEqual([...screen]);
      expect(received.commands).toEqual([{ seen: 1 }, { seen: 3 }]);
      // The same room and ID on both connections, and a fresh query on each.
      const [first, second] = received.rooms.map((room) => new URL(room, "ws://room"));
      expect(received.rooms).toHaveLength(2);
      expect([first!.pathname, second!.pathname]).toEqual([
        "/parties/main/inbox",
        "/parties/main/inbox",
      ]);
      expect(first!.searchParams.get("_pk")).toBeTruthy();
      expect(second!.searchParams.get("_pk")).toBe(first!.searchParams.get("_pk"));
      expect([first, second].map((a) => a!.searchParams.get("token"))).toEqual([
        "attempt-1",
        "attempt-2",
      ]);
    });
});

describe("home-made wrapper", () => {
  const programs = { before: homeBefore, step: homeStep, after: homeAfter };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      const { lines, received } = await session((server, show) =>
        program.start(`${server.ws}/custom`, show, "example-token"),
      );
      expect(lines).toEqual([...screen]);
      // Both connections log in before anything else, and the command arrives once.
      const auth = { op: "auth", token: "example-token" };
      expect(received.commands).toEqual([auth, { op: "seen", id: 1 }, auth, { op: "seen", id: 3 }]);
      // A queued command follows the subscriptions, as it did with the wrapper.
      expect(received.order.slice(0, 4)).toEqual(["auth", "sub:unread", "sub:mail", "seen"]);
    });
});

describe("EventSource", () => {
  const original = globalThis.EventSource;
  // Bun has no EventSource. This package follows the same standard as the browser's.
  // browser.ts runs the same programs against the real one.
  beforeAll(() => void Object.assign(globalThis, { EventSource }));
  afterAll(() => void Object.assign(globalThis, { EventSource: original }));
  const programs = { before: sseBefore, step: sseStep, after: sseAfter };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      const { lines, received } = await session((server, show) =>
        program.start(`${server.origin}/events`, show),
      );
      expect(lines).toEqual([...screen]);
      expect(received.requests.map((r) => [r.method, r.lastEventId])).toEqual([
        ["GET", null],
        ["GET", "4"],
      ]);
    });
});

describe("@microsoft/fetch-event-source", () => {
  // The library expects a page. These are the two globals it reads.
  const page = {
    window: globalThis,
    document: Object.assign(new EventTarget(), { hidden: false }),
  };
  beforeAll(() => void Object.assign(globalThis, page));
  afterAll(() => {
    Reflect.deleteProperty(globalThis, "window");
    Reflect.deleteProperty(globalThis, "document");
  });
  const programs = { before: fesBefore, step: fesStep, after: fesAfter };
  for (const [name, program] of Object.entries(programs))
    test(name, async () => {
      const { lines, received } = await session((server, show) =>
        program.start(`${server.origin}/events`, show, "example-token"),
      );
      expect(lines).toEqual([...screen]);
      const body = JSON.stringify({ folder: "inbox" });
      expect(received.requests).toEqual([
        { method: "POST", lastEventId: null, body },
        { method: "POST", lastEventId: "4", body },
      ]);
    });

  for (const [name, program] of Object.entries({ before: onceBefore, after: onceAfter }))
    test(`one answer, ${name}: the question is sent once`, async () => {
      const server = await startServer();
      try {
        expect(await program.ask(`${server.origin}/answer`, "what is new?")).toBe(answer.join(""));
        // Longer than the first retry of either library after a stream ends.
        await Bun.sleep(600);
        expect(server.received.requests).toHaveLength(1);
      } finally {
        await server.close();
      }
    });

  for (const [name, program] of Object.entries({ before: onceBefore, after: onceAfter }))
    test(`one answer cut short, ${name}: it fails and is not asked again`, async () => {
      const server = await startServer();
      try {
        const asked = program.ask(`${server.origin}/answer?cut`, "what is new?");
        expect(
          await asked.then(
            () => "answered",
            () => "failed",
          ),
        ).toBe("failed");
        await Bun.sleep(600);
        expect(server.received.requests).toHaveLength(1);
      } finally {
        await server.close();
      }
    });
});
