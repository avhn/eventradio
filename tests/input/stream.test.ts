import { expect, test } from "bun:test";
import fc from "fast-check";
import { stream } from "../stream.js";
import { fragments, octets, runs, prototypes } from "./cases.js";

const encode = new TextEncoder();
async function play(chunks: Uint8Array[], bytes: number) {
  const accepted: string[] = [];
  const feed = stream(
    { limits: { count: 4, bytes, ageMs: 500 }, maxLineBytes: Math.min(32, bytes) },
    undefined,
    (raw) => {
      if (typeof raw !== "string" || raw.includes("\0"))
        throw new TypeError("Check the stream message.");
      accepted.push(raw);
      return raw;
    },
  );
  try {
    await feed.first.reply();
    for (const chunk of chunks) {
      if (feed.first.reader.stops) break;
      await feed.first.push(chunk);
    }
    if (!feed.first.reader.stops) await feed.first.eof();
    expect(feed.log).toEqual(accepted);
    for (const text of feed.log) expect(text.split("\n").length).toBeLessThanOrEqual(4);
    const retry = feed.status().retryAt;
    const id = retry === null ? undefined : feed.retry().headers["Last-Event-ID"];
    return { log: feed.log, errors: feed.errors.map((e) => e.code), retry, id };
  } finally {
    feed.end();
  }
}

test("all byte cuts agree on decoded events, failure, resume id and retry delay", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      fragments,
      octets,
      fc.integer({ min: 8, max: 96 }),
      async (parts, noise, limit) => {
        const bytes = Uint8Array.from([
          ...encode.encode("data:42\n\n" + parts.join("") + "\rid:x\r\ndata:"),
          ...noise,
          10,
          10,
        ]);
        const whole = await play([bytes], limit);
        if (limit >= 9) expect(whole.log[0]).toBe("42");
        for (let i = 0; i <= bytes.length; i++)
          expect(await play([bytes.subarray(0, i), bytes.subarray(i)], limit)).toEqual(whole);
        expect(
          await play(
            Array.from(bytes, (b) => Uint8Array.of(b)),
            limit,
          ),
        ).toEqual(whole);
        unchanged();
      },
    ),
    runs(9101, 32),
  );
}, 30000);

test("line and event limits apply even a byte at a time", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 1, max: 40 }),
      fc.integer({ min: 1, max: 6 }),
      fc.integer({ min: 9, max: 100 }),
      async (width, count, limit) => {
        // Keep the other budgets loose so the line limit is the only reason to reject.
        const boundary = "x".repeat(27 + (width % 2));
        const line = encode.encode(`data:${boundary}\n\n`);
        const single = await play(
          Array.from(line, (byte) => Uint8Array.of(byte)),
          96,
        );
        expect(single.log).toEqual(boundary.length === 27 ? [boundary] : []);
        const text = "a".repeat(width);
        const bytes = encode.encode(("data:" + text + "\n").repeat(count) + "\n");
        const result = await play(
          Array.from(bytes, (b) => Uint8Array.of(b)),
          limit,
        );
        const fits =
          width + 5 <= 32 &&
          count <= 4 &&
          bytes.length <= limit &&
          2 * (count * (width + 1) - 1) <= limit;
        expect(result.log).toEqual(fits ? [Array<string>(count).fill(text).join("\n")] : []);
      },
    ),
    runs(9113),
  );
}, 30000);
