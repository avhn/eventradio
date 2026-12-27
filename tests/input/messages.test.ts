import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient } from "eventradio";
import { handlePush } from "eventradio/push/worker";
import { serviceWorker } from "eventradio/push";
import { fromWorker } from "eventradio/worker";
import { WorkerPeer } from "../worker-peer.js";
import { setup } from "../helper.js";
import { input, values, runs, prototypes } from "./cases.js";

async function notification(bytes: Uint8Array) {
  const seen: unknown[] = [];
  let done: Promise<void> | undefined;
  handlePush(
    {
      data: { arrayBuffer: () => bytes.slice().buffer },
      waitUntil(task) {
        done = task;
      },
    },
    (value) => {
      seen.push(value);
      return Promise.resolve();
    },
  );
  await done;
  expect(seen).toHaveLength(1);
  return seen[0];
}

test("only bounded push identifiers cross from payload to controlling worker to page", async () => {
  const unchanged = prototypes();
  const original = Object.getOwnPropertyDescriptor(navigator, "serviceWorker");
  const controller = {};
  const port = Object.assign(new EventTarget(), { controller });
  Object.defineProperty(navigator, "serviceWorker", { value: port, configurable: true });
  const pages: unknown[] = [];
  const stop = serviceWorker((value) => pages.push(value));
  try {
    await fc.assert(
      fc.asyncProperty(input, fc.integer({ min: 0, max: 130 }), async (sample, length) => {
        const encoder = new TextEncoder();
        for (const id of [...values(sample), "a".repeat(length)]) {
          const data = { ...Object.fromEntries(sample[1]), audience: "page", id };
          const expected =
            typeof id === "string" && id.length > 0 && id.length <= 128 && !/[^a-z0-9_-]/i.test(id)
              ? { audience: "page", id }
              : undefined;
          const json = JSON.stringify(data);
          for (const payload of [json, json.padEnd(4096), json.padEnd(4097)]) {
            const bytes = encoder.encode(payload);
            expect(await notification(bytes)).toEqual(bytes.length <= 4096 ? expected : undefined);
          }
          pages.length = 0;
          for (const [source, origin] of [
            [{}, location.origin],
            [controller, "https://other.invalid"],
            [controller, location.origin],
          ]) {
            port.dispatchEvent(Object.assign(new Event("message"), { data, source, origin }));
          }
          expect(pages).toEqual(expected ? [expected] : []);
        }
        expect(await notification(Uint8Array.from([255, ...sample[3]]))).toBeUndefined();
        unchanged();
      }),
      runs(9104),
    );
  } finally {
    stop();
    if (original) Object.defineProperty(navigator, "serviceWorker", original);
    else Reflect.deleteProperty(navigator, "serviceWorker");
  }
}, 30000);

test("the page validates a whole worker batch before decoding, even with a decoded flag", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      input,
      fc.integer({ min: 0, max: 4 }),
      fc.integer({ min: 1, max: 5 }),
      async (sample, index, count) => {
        const raw = values(sample)[index];
        const item = [1, "ok", 6, 5000, true];
        for (const [message, expected] of [
          [raw, 0],
          [["batch", [item, [1, raw, 0, 5000, false]]], 0],
          [["batch", [item, [1, raw, 7, 5000, false]]], 0],
          [["batch", [item, [1, raw, 6, 0, false]]], 0],
          [["batch", [item, [1, new Uint8Array(13).subarray(0, 1), 6, 5000, false]]], 0],
          [
            ["batch", Array.from({ length: count }, () => [1, "ok", 2, 5000, false])],
            count <= 2 ? count : 0,
          ],
          [["batch", [[1, raw, 6, 5000, true]]], raw === "ok" ? 1 : 0],
        ] as const) {
          const peer = new WorkerPeer();
          const time = setup();
          const seen: string[] = [];
          const feed = fromWorker(
            peer.open,
            {
              note(value: unknown) {
                if (value !== "ok") throw new TypeError("Check the worker note.");
                return "checked";
              },
            },
            { limits: { count: 2, bytes: 12, ageMs: 5000 } },
          );
          const live = createClient({ feed }, time);
          live.events.feed.note.on((value) => seen.push(value));
          await Promise.resolve();
          peer.reply(["ready", false, 1]);
          peer.reply(["joined", 1]);
          peer.reply(message);
          expect(seen).toEqual(Array<string>(expected).fill("checked"));
          live.end();
          expect(time.clock.pending()).toBe(0);
        }
        unchanged();
      },
    ),
    runs(9105),
  );
}, 30000);
