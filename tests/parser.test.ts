import { expect, test } from "bun:test";
import fc from "fast-check";
import { stream } from "./stream.js";

const bytes = new TextEncoder().encode(
  "\ufeffdata: Ō\r\n: ignored\rdata: 漢字\n\r" +
    "id: clé\revent: note\r\ndata: x:y\r\ndata:\r\n\r\n" +
    "id: no\0change\ndata\n\nretry: 612\rdata: 不",
);

async function split(widths: readonly number[]) {
  const { first, note, log, status, retry, end } = stream();
  note.on((text) => log.push(`note:${text}`));
  await first.reply();
  let start = 0;
  for (const width of widths) {
    await first.push(bytes.subarray(start, start + width));
    start += width;
    if (start >= bytes.length) break;
  }
  if (start < bytes.length) await first.push(bytes.subarray(start));
  await first.eof();
  expect(log).toEqual(["Ō\n漢字", "note:x:y\n", ""]);
  expect(status().retryAt).toBe(612);
  expect(retry().headers["Last-Event-ID"]).toBe("cl\xc3\xa9");
  end();
}

test("every byte boundary works, including inside the BOM, a character or CRLF", async () => {
  await split([]);
  await split(Array<number>(bytes.length).fill(1));
  for (let i = 0; i < bytes.length; i++) await split([i]);
});

test("random byte cuts preserve names, text, retry time and the committed ID", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.array(fc.integer({ min: 0, max: 16 }), { minLength: 5, maxLength: 60 }),
      split,
    ),
    { seed: 7134, numRuns: 250 },
  );
});

test("only the first BOM is stripped, and an invalid UTF-8 sequence becomes replacement text", async () => {
  const { first, log, end } = stream();
  await first.reply();
  await first.push(
    "\ufeff\ufeffdata: hidden\ndata: shown\n\ufeffdata: hidden\ndata: \ufeffinside\n\n",
  );
  await first.push("data:");
  await first.push(new Uint8Array([0xc3, 10, 10]));
  expect(log).toEqual(["shown\n\ufeffinside", "\ufffd"]);
  end();
});

test("fields are literal, split at the first colon and drop just one space", async () => {
  const { first, note, log, end } = stream();
  note.on((text) => log.push(`note:${text}`));
  await first.reply();
  await first.push("Data: no\n data: no\ndata : no\n: data: no\nunknown\n\n");
  await first.push("event: note\n\ndata:  a:b  \n: comment\ndata:\tb\ndata\n\n");
  await first.push('event: other\nevent: note\ndata: {"price":1}\n\n');
  await first.push("event: note\nevent\ndata:\r\rdata\rdata\r\r");
  await first.push("event: unknown\ndata: ignored\n\ndata: unfinished\n");
  await first.eof();
  expect(log).toEqual([" a:b  \n\tb\n", 'note:{"price":1}', "", "\n"]);
  end();
});

test("heartbeats and retry lines keep the ID through streams that drop", async () => {
  const { first, retry, end } = stream();
  await first.reply();
  await first.push("id: 7\ndata: one\n\n");
  await first.eof();
  for (const quiet of ["retry: 20\n\n", ": ping\n\n", "\n"]) {
    const next = retry();
    expect(next.headers["Last-Event-ID"]).toBe("7");
    await next.reply();
    await next.push(quiet);
    await next.eof();
  }
  expect(retry().headers["Last-Event-ID"]).toBe("7");
  end();
});

test("an ID commits only on a blank line, including blocks without data", async () => {
  const { first, retry, log, end } = stream();
  await first.reply();
  await first.push("id: 1\nid: 2\n\nid: no\0change\n\ndata: one\n\nid: not-yet\ndata: two\n");
  await first.eof();
  const second = retry();
  expect(second.headers["Last-Event-ID"]).toBe("2");
  await second.reply();
  await second.push("id: lost\n");
  await second.eof();
  const third = retry();
  expect(third.headers["Last-Event-ID"]).toBe("2");
  await third.reply();
  await third.push("data: new stream\n\n");
  await third.eof();
  const fourth = retry();
  expect(fourth.headers["Last-Event-ID"]).toBe("2");
  await fourth.reply();
  await fourth.push("id: 3\n\nid\n\n");
  await fourth.eof();
  expect(retry().headers).not.toHaveProperty("Last-Event-ID");
  expect(log).toEqual(["one", "new stream"]);
  end();
});

test("only a complete digits-only retry line changes the persistent delay, capped at five minutes", async () => {
  const { first, retry, status, clock, end } = stream();
  await first.reply();
  await first.push("retry: 00700\r");
  for (const value of ["", " 1", "-1", "+5", "1.5", "5s", "١", "1 ", "9\t"])
    await first.push(`retry: ${value}\n`);
  await first.push("retry: 300");
  await first.eof();
  expect(status().retryAt).toBe(700);
  const second = retry();
  await second.reply(503);
  expect(status().retryAt).toBe(1400);
  const third = retry();
  await third.reply();
  await third.push(`retry:${"9".repeat(500)}\n`);
  await third.eof();
  expect(status().retryAt).toBe(clock.now() + 300000);
  const fourth = retry();
  await fourth.reply();
  await fourth.push("retry: 0\n");
  await fourth.eof();
  expect(status().retryAt).toBe(clock.now() + 1000);
  end();
});

test("a split line may reach its byte limit, but the next byte fails before a delimiter", async () => {
  const { first, log, end, errors, message } = stream({ maxLineBytes: 7 });
  await first.reply();
  await first.push("data:");
  await first.push("é\n\ndata:é");
  expect(log).toEqual(["é"]);
  expect(errors).toHaveLength(0);
  await first.push("x");
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(message.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(first.reader.releases).toBe(1);
  end();
});

test("a growing split line retains its prefix and copies bytes before the input is reused", async () => {
  const { first, log, end } = stream();
  const block = new Uint8Array(300).fill(97);
  await first.reply();
  await first.push("data: ");
  await first.push(block);
  block.fill(98);
  await first.push(block);
  await first.push("c\r\r");
  expect(log).toEqual(["a".repeat(300) + "b".repeat(300) + "c"]);
  end();
});

test("the event budget includes the blank line and both bytes of a split CRLF", async () => {
  const { first, errors, log, end } = stream({ limits: { bytes: 10, count: 3, ageMs: 10 } });
  await first.reply();
  await first.push("data:x\r");
  await first.push("\n\r");
  expect(log).toEqual(["x"]);
  await first.push("\ndata:xy\r\n\r");
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(log).toEqual(["x"]);
  end();
});

test("standalone comments retain nothing, but extra lines inside an event count", async () => {
  const { first, errors, log, clock, end } = stream({
    limits: { bytes: 256, count: 2, ageMs: 10 },
  });
  await first.reply();
  await first.push(":pulse\nunknown\nretry:1\n:still here\nid: bad\0id\n");
  expect(clock.pending()).toBe(0);
  clock.advance(10000);
  await first.push("data:a\n:1\n\ndata:b\n:1\n:2\n\n");
  expect(log).toEqual(["a"]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  end();
});

test("a partial line or block expires without traffic and later bytes cannot extend it", async () => {
  for (const text of [": pulse", "data: held\n", "event: note\n", "id: new\n"]) {
    const { first, errors, status, clock, end } = stream({
      limits: { bytes: 128, count: 5, ageMs: 10 },
    });
    await first.reply();
    await first.push(text);
    clock.advance(9);
    await first.push(".");
    expect(status().phase).toBe("open");
    clock.advance(1);
    expect(errors.map((p) => p.code)).toEqual(["overflow"]);
    expect(first.signal.aborted).toBe(true);
    end();
  }
});

test("an overdue partial block expires even when the next read only signals EOF", async () => {
  const { first, clock, errors, end } = stream();
  await first.reply();
  await first.push("data: held\n");
  clock.jump(5000);
  await first.eof();
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  end();
});

test("a slow listener cannot reset the age of later bytes in the same chunk", async () => {
  const { first, message, retry, log, clock, errors, end } = stream({ limits: { ageMs: 10 } });
  message.on(() => clock.jump(10));
  await first.reply();
  await first.push("id:1\ndata:first\n\nid:2\ndata:late\n\n");
  expect(log).toEqual(["first"]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(retry().headers["Last-Event-ID"]).toBe("1");
  end();
});

test("a late blank line cannot publish or advance the ID before the age timer runs", async () => {
  const { first, retry, log, clock, errors, end } = stream();
  await first.reply();
  await first.push("id:1\n\nid:2\ndata:late\n");
  clock.jump(5000);
  await first.push("\n");
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(log).toEqual([]);
  expect(retry().headers["Last-Event-ID"]).toBe("1");
  end();
});
