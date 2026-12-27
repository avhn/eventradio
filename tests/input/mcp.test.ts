import { expect, test } from "bun:test";
import fc from "fast-check";
import { fakeClock } from "eventradio/testing";
import { serveTrace } from "../../src/mcp.js";
import { input, values, runs, prototypes } from "./cases.js";

const encode = new TextEncoder();
const request = {
  jsonrpc: "2.0",
  id: 1,
  method: "resources/read",
  params: {
    uri: "eventradio://local/trace",
    _meta: {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities": {},
    },
  },
};
const row = { n: 1, ms: 0, source: "desk", code: "open" };
const report = { version: 1, evicted: 0, rows: [row] };
const line = JSON.stringify(request);

async function exchange(value: unknown, ...chunks: Uint8Array[]) {
  const clock = fakeClock();
  const lines: string[] = [];
  let reads = 0;
  await serveTrace(
    () => {
      reads++;
      return value;
    },
    {
      clock,
      input: {
        [Symbol.asyncIterator]() {
          const iterator = chunks.values();
          return { next: () => Promise.resolve(iterator.next()) };
        },
      },
      write(text) {
        lines.push(text);
      },
    },
  );
  expect(clock.pending()).toBe(0);
  for (const reply of lines) {
    expect(encode.encode(reply).length).toBeLessThanOrEqual(256 * 1024);
    expect(JSON.parse(reply)).toMatchObject({ jsonrpc: "2.0" });
  }
  return { lines, reads };
}

test("a single JSON-RPC request has the same bounded answer across UTF-8 and line cuts", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      input,
      fc.integer({ min: 0, max: 4 }),
      fc.integer({ min: 0, max: 65537 }),
      async (sample, index, cut) => {
        const raw = values(sample)[index];
        const object = Object.fromEntries(sample[1]);
        for (const bytes of [
          Uint8Array.from([...sample[3].filter((n) => n !== 10), 10]),
          encode.encode(JSON.stringify(raw) + "\n"),
          encode.encode(JSON.stringify({ ...request, ...object }) + "\n"),
          encode.encode(
            JSON.stringify({ ...request, params: { ...request.params, _meta: raw } }) + "\n",
          ),
          encode.encode(
            JSON.stringify({
              ...request,
              method: "tools/call",
              params: { ...request.params, name: "summary", arguments: raw },
            }) + "\n",
          ),
          encode.encode(line.padEnd(65535 + (cut % 3)) + "\n"),
        ]) {
          const i = cut % (bytes.length + 1);
          const whole = await exchange(report, bytes);
          expect(await exchange(report, bytes.subarray(0, i), bytes.subarray(i))).toEqual(whole);
          expect(whole.lines.length).toBeLessThanOrEqual(1);
          if (bytes.length >= 65536) expect(whole.reads).toBe(Number(bytes.length <= 65537));
        }
        unchanged();
      },
    ),
    runs(9108),
  );
}, 30000);

test("an invalid or excessive report never reaches the resource reader", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      input,
      fc.integer({ min: 0, max: 4 }),
      fc.integer({ min: 0, max: 2049 }),
      async (sample, index, length) => {
        const raw = values(sample)[index];
        const rows = Array.from({ length }, (_, i) => ({
          ...row,
          n: i + 1,
          source: "a".repeat(96),
        }));
        const large = { ...report, rows };
        for (const value of [
          report,
          raw,
          { ...report, rows: [row, raw] },
          { ...report, rows: [{ ...row, code: raw }] },
          { ...report, ["__proto__"]: raw },
          large,
        ]) {
          const reply = await exchange(value, encode.encode(line + "\n"));
          expect(reply.reads).toBe(1);
          expect(reply.lines).toHaveLength(1);
          const answer = JSON.parse(reply.lines[0]!) as {
            error?: unknown;
            result?: { contents: { text: string }[] };
          };
          if (
            value === report ||
            (value === large &&
              length <= 2048 &&
              encode.encode(JSON.stringify(large)).length <= 131072)
          )
            expect(answer.result?.contents[0]?.text).toBe(JSON.stringify(value));
          else expect(answer.error).toBeDefined();
        }
        unchanged();
      },
    ),
    runs(9109, 24),
  );
}, 30000);
