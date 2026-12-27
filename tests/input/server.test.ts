import { expect, test } from "bun:test";
import fc from "fast-check";
import { createHub } from "eventradio/server";
import { fakeClock } from "eventradio/testing";
import { input, values, runs, prototypes } from "./cases.js";

const limit = 128;
function fixture() {
  const clock = fakeClock();
  const calls: unknown[] = [];
  const hub = createHub<{ note: typeof String }, string>({
    clock,
    limits: { frameBytes: limit },
    history: { epoch: 1 },
    authorize(_, event, key) {
      calls.push([event, key]);
      return false;
    },
  });
  return { hub, clock, calls };
}

test("only complete, bounded join commands reach authorization", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      input,
      fc.integer({ min: 0, max: 4 }),
      fc.integer({ min: 0, max: 130 }),
      async (sample, index, width) => {
        const raw = values(sample)[index];
        const join = { join: "note", id: 1 };
        const key = "字".repeat(width);
        const keyed = JSON.stringify({ ...join, key });
        for (const [frame, expected] of [
          [sample[2].join(""), []],
          [JSON.stringify(raw), []],
          [Uint8Array.from(sample[3]).buffer, []],
          [JSON.stringify({ ...join, leave: raw }), []],
          [JSON.stringify({ ...join, ["__proto__"]: raw }), []],
          [
            JSON.stringify({ ...join, id: raw }),
            Number.isSafeInteger(raw) && Number(raw) > 0 ? [["note", undefined]] : [],
          ],
          [JSON.stringify(join).padEnd(width), width <= limit ? [["note", undefined]] : []],
          [keyed, new TextEncoder().encode(keyed).length <= limit ? [["note", key]] : []],
        ] as const) {
          const { hub, clock, calls } = fixture();
          const codes: number[] = [];
          const peer = hub.open(
            {
              bufferedAmount: 0,
              send() {},
              close(code) {
                codes.push(code);
              },
            },
            "reader",
          );
          peer.message(frame);
          await Promise.resolve();
          expect(calls).toEqual([...expected]);
          expect(codes).toEqual(expected.length ? [] : [4002]);
          peer.close();
          expect(clock.pending()).toBe(0);
        }
        unchanged();
      },
    ),
    runs(9110),
  );
}, 30000);

test("history rejects extra parameters, malformed cursors and oversized URLs before authorization", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(input, fc.integer({ min: 0, max: 4 }), async (sample, index) => {
      const raw = values(sample)[index];
      const cursor = encodeURIComponent(JSON.stringify(raw));
      const key = sample[2].join("").replace(/\ud800/gu, "\ufffd");
      const encoded = new URLSearchParams({ event: "note", key }).toString();
      for (const [search, valid] of [
        [encoded, true],
        [encoded + "&event=note", false],
        [encoded + "&__proto__=" + cursor, false],
        [encoded + "&after=" + cursor, Number.isSafeInteger(raw) && Number(raw) >= 0],
        [encoded + "&head=" + cursor + "&next=x", false],
        [encoded + "&after=0&head=1&next=x", true],
        [encoded + "&after=%" + cursor, false],
      ] as const) {
        const { hub, calls, clock } = fixture();
        const request = new Request("https://example.org/?" + search);
        const allowed = valid && new TextEncoder().encode(request.url).length <= limit;
        const response = await hub.respond(request, "reader");
        expect(response.status).toBe(allowed ? 403 : 400);
        expect(calls).toEqual(allowed ? [["note", key]] : []);
        expect(clock.pending()).toBe(0);
      }
      unchanged();
    }),
    runs(9111),
  );
}, 30000);
