import { expect, test } from "bun:test";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { serveTrace } from "../src/mcp.js";
import { fakeClock } from "../src/testing.js";
import { createRecorder } from "../src/trace.js";

const uri = "eventradio://local/trace";
const version = "2026-07-28";
const meta = {
  "io.modelcontextprotocol/protocolVersion": version,
  "io.modelcontextprotocol/clientCapabilities": {},
};
const row = { n: 1, ms: 0, source: "desk", code: "open" };
const report = { version: 1, evicted: 0, rows: [row] };

function request(id: number | string, method: string, params = {}) {
  return JSON.stringify({ jsonrpc: "2.0", id, method, params: { _meta: meta, ...params } }) + "\n";
}

function wire(input: string) {
  return new TextEncoder().encode(input);
}

// Advance the producer only when the server asks for the next chunk.
function chunks(generate: () => Generator<Uint8Array>): AsyncIterable<Uint8Array> {
  return {
    [Symbol.asyncIterator]() {
      const input = generate();
      return { next: () => Promise.resolve(input.next()) };
    },
  };
}

async function exchange(text: string, read: () => unknown = () => report) {
  const lines: string[] = [];
  await serveTrace(read, {
    input: chunks(function* () {
      const bytes = wire(text);
      for (let i = 0; i < bytes.length; i += 37) yield bytes.subarray(i, i + 37);
    }),
    write(line) {
      lines.push(line);
    },
  });
  return lines.map((line) => {
    expect(line).toMatch(/^[^\r\n]+\n$/);
    expect(wire(line).length).toBeLessThanOrEqual(256 * 1024);
    return JSON.parse(line) as {
      jsonrpc: string;
      id?: string | number;
      result?: { resultType: string; structuredContent?: unknown; isError?: boolean };
      error?: { code: number; message: string; data?: unknown };
    };
  });
}

test("the official client discovers the subprocess and reads a fresh report for every question", async () => {
  const dir = await mkdtemp(join(tmpdir(), "trace-"));
  const file = join(dir, "report.json");
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [join(import.meta.dir, "../src/cli.ts"), "mcp", file],
    stderr: "pipe",
  });
  const client = new Client(
    { name: "test", version: "1" },
    { versionNegotiation: { mode: "auto" } },
  );
  const errors: unknown[] = [];
  client.onerror = (error) => errors.push(error);
  transport.stderr?.on("data", (chunk) => errors.push(chunk));
  try {
    await Bun.write(file, JSON.stringify(report));
    await client.connect(transport);
    expect(client.getServerVersion()?.name).toBe("eventradio");
    expect(client.getServerCapabilities()).toMatchObject({ resources: {}, tools: {} });
    expect((await client.listResources()).resources).toMatchObject([
      { uri, mimeType: "application/json" },
    ]);
    expect((await client.listResourceTemplates()).resourceTemplates).toEqual([]);
    expect((await client.readResource({ uri })).contents).toMatchObject([
      { uri, text: JSON.stringify(report) },
    ]);
    const { tools } = await client.listTools();
    expect(tools.map(({ name }) => name)).toEqual(["summary", "find", "explain"]);
    for (const tool of tools) expect(tool.annotations?.readOnlyHint).toBe(true);
    const clock = fakeClock();
    const recorder = createRecorder({ clock, limits: { count: 3 } });
    recorder.trace({ source: "desk", code: "open" });
    recorder.trace({ source: "news", code: "down" });
    clock.advance(2);
    const route = { source: "desk", channel: 3, event: "quote" };
    recorder.trace({ ...route, code: "gap", distance: 2 });
    clock.advance(1);
    recorder.trace({ ...route, code: "replay" });
    await Bun.write(file, JSON.stringify(recorder.read()));
    const summary = await client.callTool({ name: "summary" });
    expect(summary.structuredContent).toEqual({
      retained: 3,
      evicted: 1,
      counts: { down: 1, gap: 1, replay: 1 },
    });
    expect(summary.content).toEqual([
      { type: "text", text: JSON.stringify(summary.structuredContent) },
    ]);
    const find = await client.callTool({
      name: "find",
      arguments: { source: "desk", code: "gap", fromMs: 2, toMs: 2 },
    });
    expect(find.structuredContent).toMatchObject({ rows: [recorder.read().rows[1]] });
    const explanation = await client.callTool({ name: "explain", arguments: { channel: 3 } });
    expect(explanation.structuredContent).toMatchObject({
      rows: [
        { code: "gap", explanation: "The next position revealed a gap in the sequence." },
        { code: "replay", explanation: "The channel requested a replay." },
      ],
    });
    expect((await client.callTool({ name: "find", arguments: { code: "wrong" } })).isError).toBe(
      true,
    );
    for (const bad of [
      "{}",
      "[".repeat(10000),
      " ".repeat(131073) + JSON.stringify(report),
      '{"version":1,"evicted":2,"evicted":0,"rows":[]}',
      JSON.stringify({ ...report, rows: [{ ...row, token: "private" }] }),
    ]) {
      await Bun.write(file, bad);
      const failed = await client.callTool({ name: "summary" });
      expect(failed.isError).toBe(true);
      expect(failed.content[0]?.type === "text" && failed.content[0].text).toContain("report");
    }
    await Bun.write(file, JSON.stringify(report));
    expect((await client.readResource({ uri })).contents).toMatchObject([
      { text: JSON.stringify(report) },
    ]);
    expect(errors).toEqual([]);
  } finally {
    await client.close();
    await rm(dir, { recursive: true });
  }
});

test("requests negotiate independently and invalid methods and URIs cannot select files", async () => {
  let reads = 0;
  const lines = await exchange(
    [
      request("one", "server/discover", {
        _meta: { ...meta, "io.modelcontextprotocol/protocolVersion": "2099-01-01" },
      }),
      request(2, "tools/list", { _meta: {} }),
      request(3, "initialize"),
      request(4, "resources/read", { uri: "file:///private" }),
      request(5, "tools/call", { name: "private" }),
      request(6, "tools/call", { name: "find", arguments: { path: "private" } }),
      request(7, "private"),
      request(8, "resources/list", { _meta: { ...meta, "io.modelcontextprotocol/clientInfo": 1 } }),
      request(9, "server/discover"),
    ].join(""),
    () => ++reads,
  );
  const byId = new Map(lines.map((line) => [line.id, line]));
  expect(reads).toBe(0);
  expect(byId.get("one")?.error).toMatchObject({
    code: -32022,
    data: { requested: "2099-01-01", supported: [version] },
  });
  for (const id of [2, 4, 5, 8]) expect(byId.get(id)?.error?.code).toBe(-32602);
  expect(byId.get(3)?.error?.message).toContain(version);
  expect(byId.get(6)?.result?.isError).toBe(true);
  expect(byId.get(7)?.error?.code).toBe(-32601);
  // The client supplies defaults when a server omits these mandatory cache hints.
  expect(byId.get(9)?.result).toMatchObject({
    resultType: "complete",
    supportedVersions: [version],
    ttlMs: 0,
    cacheScope: "private",
    _meta: { "io.modelcontextprotocol/serverInfo": { name: "eventradio" } },
  });
  expect(JSON.stringify(lines.filter((line) => line.id !== 9))).not.toContain("private");
});

test("invalid reserved metadata never reads a report and extensions are allowed", async () => {
  const caps = "io.modelcontextprotocol/clientCapabilities";
  const info = "io.modelcontextprotocol/clientInfo";
  const log = "io.modelcontextprotocol/logLevel";
  const client = { name: "sample", version: "1" };
  const icon = { src: "icon.png", sizes: ["48x48"], mimeType: "image/png", theme: "light" };
  let reads = 0;
  async function ask(fields: object) {
    const [reply] = await exchange(
      request(1, "resources/read", { uri, _meta: { ...meta, ...fields } }),
      () => {
        reads++;
        return report;
      },
    );
    return reply;
  }
  const invalid = [
    { progressToken: false },
    { progressToken: 1.5 },
    { [log]: "LOUD" },
    ...[
      { roots: { listChanged: "no" } },
      { sampling: { tools: [] } },
      { sampling: { context: false } },
      { elicitation: { form: { applyDefaults: 1 } } },
      { elicitation: { url: null } },
      { experimental: { feature: false } },
      { extensions: { custom: "no" } },
    ].map((value) => ({ [caps]: value })),
    ...[
      { title: 2 },
      { websiteUrl: false },
      { description: [] },
      { icons: false },
      { icons: [{}] },
      { icons: [{ ...icon, sizes: [1] }] },
      { icons: [{ ...icon, theme: "other" }] },
      { icons: [{ ...icon, mimeType: 1 }] },
    ].map((value) => ({ [info]: { ...client, ...value } })),
  ];
  const errors = [];
  for (const fields of invalid) errors.push((await ask(fields))?.error?.code);
  expect(reads).toBe(0);
  expect(errors).toEqual(invalid.map(() => -32602));
  const valid = await ask({
    [info]: { ...client, icons: [icon] },
    [log]: "notice",
    progressToken: 0,
    [caps]: {
      roots: { listChanged: false },
      sampling: { tools: {}, context: {} },
      elicitation: { form: { applyDefaults: true }, url: {} },
      extensions: { custom: { flag: true } },
      future: true,
    },
    "example.org/custom": [1, 2],
  });
  expect(valid?.result?.resultType).toBe("complete");
  expect(reads).toBe(1);
});

test("rejects extra, nested and unsafe report fields without calling getters or serializers", async () => {
  let calls = 0;
  const unsafe = () => ++calls;
  for (const value of [
    null,
    { ...report, version: 2 },
    { ...report, evicted: -1 },
    { ...report, key: "private" },
    {
      ...report,
      get rows() {
        return unsafe();
      },
    },
    {
      ...report,
      get then() {
        return unsafe();
      },
    },
    { ...report, rows: Object.assign([row], { toJSON: unsafe }) },
    { ...report, rows: Object.defineProperty([row], 0, { enumerable: false }) },
    { ...report, rows: [{ ...row, channel: 2 ** 32 }] },
    { ...report, rows: [row, row] },
    {
      ...report,
      rows: [
        { ...row, ms: 2 },
        { ...row, n: 2 },
      ],
    },
    { ...report, rows: Array.from({ length: 2049 }, (_, i) => ({ ...row, n: i + 1 })) },
    {
      ...report,
      rows: Array.from({ length: 1024 }, (_, i) => ({ ...row, n: i + 1, source: "a".repeat(120) })),
    },
    ...[
      { code: "private" },
      { n: 0 },
      { ms: Infinity },
      { event: {} },
      { channel: -1 },
      { source: "https://private" },
      { source: "a".repeat(131073) },
      { distance: 1.1 },
      { key: "private" },
      { data: ["private"] },
      { toJSON: unsafe },
    ].map((fields) => ({ ...report, rows: [{ ...row, ...fields }] })),
  ]) {
    const [reply] = await exchange(request(1, "resources/read", { uri }), () => value);
    expect(reply?.error?.code).toBe(-32603);
    expect(JSON.stringify(reply)).not.toContain("private");
  }
  expect(calls).toBe(0);
});

test("broken framing rejects batches and oversized lines, then resumes at the next newline", async () => {
  const lines = await exchange(
    "[{}]\n{\n" + "x".repeat(65537) + "\n" + request("é", "server/discover"),
  );
  expect(
    lines
      .filter((line) => line.error)
      .map((line) => line.error?.code)
      .sort(),
  ).toEqual([-32600, -32700, -32700]);
  expect(lines.find((line) => line.id === "é")?.result?.resultType).toBe("complete");
});

test("a client can reuse an id after receiving a reply while the writer finishes draining", async () => {
  const clock = fakeClock();
  const received = Promise.withResolvers<void>();
  const drained = Promise.withResolvers<void>();
  const output: string[] = [];
  await serveTrace(() => report, {
    clock,
    input: {
      async *[Symbol.asyncIterator]() {
        yield wire(request(1, "ping"));
        await received.promise;
        yield wire(request(1, "resources/read", { uri }));
        drained.resolve();
      },
    },
    async write(line) {
      output.push(line);
      received.resolve();
      await drained.promise;
    },
  });
  expect(output).toHaveLength(2);
  expect(output[1]).toContain("desk");
  expect(clock.pending()).toBe(0);
});

test("a cancellation suppresses the pending reply and duplicate IDs never start another read", async () => {
  let reads = 0;
  const pending = Promise.withResolvers<unknown>();
  const output: string[] = [];
  const read = request(0, "resources/read", { uri });
  await serveTrace(
    () => {
      reads++;
      return pending.promise;
    },
    {
      input: chunks(function* () {
        yield wire(read + read);
        yield wire(
          '{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0}}\n',
        );
        pending.resolve(report);
        yield wire(request("ok", "resources/list"));
      }),
      write(line) {
        output.push(line);
      },
    },
  );
  expect(reads).toBe(1);
  expect(output).toHaveLength(2);
  expect(output.join("")).toContain("-32600");
  expect(output.join("")).toContain('"id":"ok"');
});

async function cancelWhileBlocked(first: string, prefix: string, requestId: number) {
  const clock = fakeClock();
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const output: { id?: number; error?: { code: number } }[] = [];
  const cancel = { jsonrpc: "2.0", method: "notifications/cancelled", params: { requestId } };
  await serveTrace(() => report, {
    clock,
    input: {
      async *[Symbol.asyncIterator]() {
        yield wire(first);
        await started.promise;
        // Let the reads settle, then give the server a turn to parse the next chunk.
        await new Promise<void>((resolve) => setImmediate(resolve));
        setImmediate(release.resolve);
        yield wire(prefix + JSON.stringify(cancel) + "\n");
      },
    },
    async write(line) {
      output.push(JSON.parse(line) as (typeof output)[number]);
      if (output.length === 1) {
        started.resolve();
        await release.promise;
      }
    },
  });
  expect(clock.pending()).toBe(0);
  return output;
}

for (const [name, prefix] of [
  ["busy", request(5, "resources/read", { uri })],
  ["duplicate", request(3, "ping")],
  ["malformed", "{\n".repeat(40)],
  ["oversized", "x".repeat(65537) + "\n"],
] as const) {
  test(`a blocked write cannot hide a buffered cancellation after a request error (${name})`, async () => {
    const first = [1, 2, 3, 4].map((id) => request(id, "resources/read", { uri })).join("");
    const output = await cancelWhileBlocked(first, prefix, 2);
    expect(output.filter((item) => !item.error).map((item) => item.id)).toEqual([1, 3, 4]);
    expect(output.filter((item) => item.error)).toHaveLength(prefix.split("\n").length - 1);
  });
}

test("cancellation in the next chunk wins when the error queue is already full", async () => {
  const full = "{\n".repeat(4);
  const output = await cancelWhileBlocked(request(1, "resources/read", { uri }) + full, full, 1);
  expect(output).toHaveLength(8);
  for (const line of output) expect(line.error?.code).toBe(-32700);
});

test("a blocked writer bounds the backlog of malformed requests", async () => {
  let supplied = 0,
    sent = 0,
    backlog = 0;
  await serveTrace(() => report, {
    input: chunks(function* () {
      while (supplied < 20) {
        supplied++;
        yield wire("{\n");
      }
    }),
    async write() {
      if (!sent) {
        await new Promise<void>((resolve) => setImmediate(resolve));
        backlog = supplied;
      }
      sent++;
    },
  });
  // Four replies and at most one chunk already pulled from the input iterator.
  expect(backlog).toBeLessThanOrEqual(5);
  expect(sent).toBe(20);
});

test("an unfinished frame expires before a late newline and all timers stop at EOF", async () => {
  const clock = fakeClock();
  const output: string[] = [];
  await serveTrace(() => report, {
    clock,
    input: chunks(function* () {
      yield wire(request(1, "resources/list").trimEnd());
      clock.advance(5000);
      yield wire("\n" + request(2, "resources/list"));
    }),
    write(line) {
      output.push(line);
    },
  });
  expect(output).toHaveLength(2);
  expect(output[0]).toContain("-32700");
  expect(output[1]).toContain('"id":2');
  expect(clock.pending()).toBe(0);
});

test("unknown IDs are omitted, known IDs survive errors and malformed UTF-8 is rejected", async () => {
  const output: string[] = [];
  await serveTrace(() => report, {
    input: chunks(function* () {
      yield Uint8Array.of(0xff, 10);
      yield wire('{"jsonrpc":"2.0","id":"known","method":false}\n');
      yield wire('{"jsonrpc":"2.0","id":null,"method":"ping"}\n');
      yield wire('{"jsonrpc":"2.0","method":"notifications/ignored"}\n');
    }),
    write(line) {
      output.push(line);
    },
  });
  expect(output).toHaveLength(3);
  expect(output[0]).toContain("-32700");
  expect(output[0]).not.toContain('"id"');
  expect(output[1]).toContain('"id":"known"');
  expect(output[2]).not.toContain('"id"');
});

test("a large result can be read a page at a time without losing matching rows", async () => {
  const rows = Array.from({ length: 66 }, (_, i) => ({ ...row, n: i + 1, ms: i }));
  const page = (after: number) =>
    request(after, "tools/call", { name: "find", arguments: { after } });
  const [first, last] = await exchange(page(0) + page(64), () => ({ ...report, rows }));
  expect(first?.result?.structuredContent).toEqual({
    evicted: 0,
    rows: rows.slice(0, 64),
    nextAfter: 64,
  });
  expect(last?.result?.structuredContent).toEqual({ evicted: 0, rows: rows.slice(64) });
});

test("four pending reads bound the work and slow output is written one line at a time", async () => {
  const clock = fakeClock();
  const waiting = Promise.withResolvers<void>();
  const read = Promise.withResolvers<unknown>();
  let reads = 0,
    writers = 0,
    peak = 0;
  const lines: string[] = [];
  await serveTrace(
    () => {
      reads++;
      return read.promise;
    },
    {
      clock,
      input: chunks(function* () {
        yield wire([1, 2, 3, 4, 5].map((id) => request(id, "resources/read", { uri })).join(""));
        waiting.resolve();
      }),
      async write(line) {
        peak = Math.max(peak, ++writers);
        lines.push(line);
        if (lines.length === 1) {
          read.resolve(report);
          await read.promise;
        } else await waiting.promise;
        writers--;
      },
    },
  );
  expect(peak).toBe(1);
  expect(reads).toBe(4);
  expect(lines).toHaveLength(5);
  expect(lines[0]).toContain("-32603");
  expect(clock.pending()).toBe(0);
});

test("a burst of tool calls cannot keep reading the file, even one call at a time", async () => {
  const clock = fakeClock();
  const output: string[] = [];
  let reads = 0;
  let reply = Promise.withResolvers<void>();
  await serveTrace(
    () => {
      reads++;
      return report;
    },
    {
      clock,
      input: {
        async *[Symbol.asyncIterator]() {
          for (let id = 1; id <= 35; id++) {
            // A clock rollback cannot start a second burst, even through the resource route.
            if (id === 34) clock.jump(-1);
            if (id === 35) clock.advance(1000);
            reply = Promise.withResolvers<void>();
            yield wire(
              id === 34
                ? request(id, "resources/read", { uri })
                : request(id, "tools/call", { name: "summary" }),
            );
            await reply.promise;
          }
        },
      },
      write(line) {
        output.push(line);
        reply.resolve();
      },
    },
  );
  expect(reads).toBe(33);
  expect(output[31]).toContain("structuredContent");
  expect(output[32]).toContain('"isError":true');
  expect(output[33]).toContain("limit");
  expect(output[34]).toContain("structuredContent");
  expect(clock.pending()).toBe(0);
});

test("a report that finishes after the deadline is not sent even when the timer was late", async () => {
  const clock = fakeClock();
  const output: string[] = [];
  await serveTrace(
    () => {
      clock.jump(5000);
      return report;
    },
    {
      clock,
      input: chunks(function* () {
        yield wire(request(1, "resources/read", { uri }));
      }),
      write(line) {
        output.push(line);
      },
    },
  );
  expect(output).toHaveLength(1);
  expect(output[0]).toContain("-32603");
  expect(output[0]).not.toContain("desk");
  expect(clock.pending()).toBe(0);
});

test("a cancelled read need not settle for the server to stop", async () => {
  const clock = fakeClock();
  let writes = 0;
  await serveTrace(() => new Promise(() => {}), {
    clock,
    input: chunks(function* () {
      yield wire(request(1, "resources/read", { uri }));
      yield wire('{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}\n');
    }),
    write() {
      writes++;
    },
  });
  expect(writes).toBe(0);
  expect(clock.pending()).toBe(0);
});

test("a broken output pipe stops the input iterator even if no more bytes arrive", async () => {
  const clock = fakeClock();
  let writes = 0,
    returned = false;
  const input: AsyncIterable<Uint8Array> = {
    [Symbol.asyncIterator]() {
      let first = true;
      return {
        next() {
          if (!first) return new Promise<IteratorResult<Uint8Array>>(() => {});
          first = false;
          return Promise.resolve({
            done: false as const,
            value: wire(request(1, "ping") + request(2, "ping")),
          });
        },
        return() {
          returned = true;
          return Promise.resolve({ done: true as const, value: undefined });
        },
      };
    },
  };
  const failure = new Error("Broken pipe.");
  const serving = serveTrace(() => report, {
    input,
    clock,
    write() {
      writes++;
      throw failure;
    },
  });
  expect(await serving.catch((cause: unknown) => cause)).toBe(failure);
  expect(writes).toBe(1);
  expect(returned).toBe(true);
  expect(clock.pending()).toBe(0);
});

test("explain includes the source's refusal and separates channel retries from reconnects", async () => {
  const route = { event: "quote", channel: 2 };
  const rows = [
    { code: "retry" },
    { code: "open" },
    { ...route, code: "join" },
    { ...route, code: "snapshot" },
    { ...route, code: "retry" },
    { ...route, channel: 3, code: "refused" },
    { source: "other", code: "refused" },
    { code: "down" },
    { ...route, code: "leave" },
    { code: "refused" },
  ].map((fields, i) => ({ ...row, n: i + 1, ...fields }));
  async function explain(channel: number, after = 0) {
    const [reply] = await exchange(
      request(1, "tools/call", { name: "explain", arguments: { channel, after } }),
      () => ({ ...report, rows }),
    );
    return reply?.result?.structuredContent;
  }
  expect(await explain(2)).toMatchObject({
    rows: [
      { n: 1, scope: "source", explanation: "The source scheduled another attempt." },
      { n: 2, scope: "source" },
      { n: 3, scope: "channel" },
      { n: 4, scope: "channel" },
      { n: 5, scope: "channel", explanation: "The channel scheduled another attempt." },
      { n: 8, scope: "source", explanation: "The connection or opening attempt ended." },
      { n: 9, scope: "channel" },
      {
        n: 10,
        code: "refused",
        scope: "source",
        explanation: "A permanent refusal stopped retries.",
      },
    ],
  });
  expect(await explain(2, 9)).toMatchObject({ rows: [{ n: 10, scope: "source" }] });
  expect(await explain(99)).toEqual({ rows: [], evicted: 0 });
});

test("find intersects every filter and accepts both time boundaries", async () => {
  const rows = [
    { ...row, n: 1, ms: 1 },
    { ...row, n: 2, ms: 2 },
    { ...row, n: 3, ms: 2, source: "elsewhere" },
    { ...row, n: 4, ms: 2, code: "down" },
    { ...row, n: 5, ms: 3 },
    { ...row, n: 6, ms: 4 },
  ];
  const message = request(1, "tools/call", {
    name: "find",
    arguments: { source: "desk", code: "open", fromMs: 2, toMs: 3 },
  });
  const [reply] = await exchange(message, () => ({ ...report, rows }));
  expect(reply?.result?.structuredContent).toEqual({ evicted: 0, rows: [rows[1], rows[4]] });
});
