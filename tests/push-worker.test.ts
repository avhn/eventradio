import { expect, test } from "bun:test";
import { forwardPush, handlePush, type PushInput } from "eventradio/push/worker";
import type { Hint } from "eventradio/push";

const hint = { audience: "login_7", id: "D7" };
const payload = JSON.stringify(hint);

function message(text: string | null, notification?: object) {
  const tasks: Promise<void>[] = [];
  let reads = 0;
  const event: PushInput = {
    data:
      text === null
        ? null
        : {
            arrayBuffer() {
              reads++;
              return new TextEncoder().encode(text).buffer;
            },
          },
    ...(notification && { notification }),
    waitUntil(task) {
      tasks.push(task);
    },
  };
  return { event, tasks, reads: () => reads };
}

test("waitUntil covers the whole visible notification and forwarding task", async () => {
  const { event, tasks, reads } = message(payload.padEnd(4096));
  let complete!: () => void;
  const pending = new Promise<void>((resolve) => {
    complete = resolve;
  });
  const log: unknown[] = [];
  handlePush(event, async (value, needsNotification) => {
    log.push(value, needsNotification);
    await pending;
    log.push("shown");
  });
  expect(tasks).toHaveLength(1);
  await Promise.resolve();
  expect(log).toEqual([hint, true]);
  expect(reads()).toBe(1);
  complete();
  await tasks[0];
  expect(log).toEqual([hint, true, "shown"]);
});

test("null, malformed, excessive and untrusted payloads still request a generic notification", async () => {
  for (const text of [
    null,
    "",
    "{",
    "null",
    "[]",
    payload.padEnd(4097),
    JSON.stringify({ ...hint, id: "" }),
    JSON.stringify({ ...hint, id: "A".repeat(129) }),
    JSON.stringify({ ...hint, audience: 1 }),
    JSON.stringify({ id: hint.id, title: "text" }),
  ]) {
    const { event, tasks } = message(text);
    const log: unknown[] = [];
    handlePush(event, (value, needsNotification) => {
      log.push(value, needsNotification);
      return Promise.resolve();
    });
    await tasks[0];
    expect(log).toEqual([undefined, true]);
  }
});

test("notification fields in the payload never reach the policy or excuse a visible notification", async () => {
  const { event, tasks } = message(JSON.stringify({ ...hint, title: "text", notification: {} }));
  const log: unknown[] = [];
  handlePush(event, (value, needsNotification) => {
    log.push(value, needsNotification);
    return Promise.resolve();
  });
  await tasks[0];
  expect(log).toEqual([hint, true]);
});

test("only a browser-provided declarative notification covers the visible effect", async () => {
  const { event, tasks } = message(null, { title: "Activity" });
  const log: unknown[] = [];
  handlePush(event, (value, needsNotification) => {
    log.push(value, needsNotification);
    return Promise.resolve();
  });
  await tasks[0];
  expect(log).toEqual([undefined, false]);
});

test("a failed payload read still calls the policy and a failure to notify reaches waitUntil", async () => {
  const { event, tasks } = message(null);
  const failure = new Error("Could not display the notification.");
  const broken = {
    arrayBuffer(): never {
      throw new Error("Unreadable.");
    },
  };
  handlePush({ ...event, data: broken }, (value, needsNotification) => {
    expect(value).toBeUndefined();
    expect(needsNotification).toBe(true);
    throw failure;
  });
  expect(tasks).toHaveLength(1);
  expect(await tasks[0]!.catch((error: unknown) => error)).toBe(failure);
});

test("a fresh worker sends only the identifiers to every window, including first visits", async () => {
  const log: [string, Hint][] = [];
  const windows = ["current", "other", "first"].map((id) => ({
    postMessage(value: Hint) {
      log.push([id, value]);
    },
  }));
  const clients = {
    matchAll(options: unknown) {
      expect(options).toEqual({ type: "window", includeUncontrolled: true });
      return Promise.resolve(windows);
    },
  };
  const raw = { ...hint, link: "/inbox" };
  const sent = forwardPush(clients, raw);
  raw.audience = "another";
  expect(await sent).toBe(3);
  expect(log).toEqual([
    ["current", hint],
    ["other", hint],
    ["first", hint],
  ]);
  expect(await forwardPush(clients, { ...hint, id: "" })).toBe(0);
  expect(log).toHaveLength(3);
});
