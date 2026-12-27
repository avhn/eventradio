import { version } from "./version.js";
import { protocolVersion, validId } from "./mcp-meta.js";
import { badReport, checkedReport, object, query, tools } from "./mcp-report.js";
import { defaults } from "./time.js";
import type { Report } from "./trace.js";
import type { Clock, Stop } from "./types.js";

const protocol = "2026-07-28";
const uri = "eventradio://local/trace";
const mimeType = "application/json";
const fresh = { ttlMs: 0, cacheScope: "private" };
const identity = { "io.modelcontextprotocol/serverInfo": { name: "eventradio", version } };
type Id = number | string;

function error(code: number, message: string, data?: object) {
  return { error: { code, message, data } };
}
function complete(fields: object) {
  return { result: { resultType: "complete", _meta: identity, ...fields } };
}
function failed(text: string) {
  return complete({ isError: true, content: [{ type: "text", text }] });
}
const invalid = error(-32600, "Send one JSON-RPC request with a unique string or integer ID.");
const malformed = error(
  -32700,
  "Send one UTF-8 JSON message per line within 64 KiB and five seconds.",
);
const parameters = error(
  -32602,
  "Check the trace request parameters and the required MCP metadata.",
);
const unreadable = error(-32603, badReport);
const busy = "The trace read limit was reached. Wait a second before trying again.";

async function respond(method: string, params: unknown, load: () => Promise<Report | undefined>) {
  if (method === "initialize")
    return error(-32601, `Use MCP ${protocol} metadata on each request instead of initialize.`);
  if (!object(params)) return parameters;
  const requested = protocolVersion(params._meta);
  if (requested === undefined) return parameters;
  if (requested !== protocol)
    return error(-32022, `Use MCP ${protocol} for the trace server.`, {
      supported: [protocol],
      requested,
    });
  if (method.endsWith("/list") && params.cursor !== undefined) return parameters;
  switch (method) {
    case "ping":
      return complete({});
    case "server/discover":
      return complete({
        ...fresh,
        supportedVersions: [protocol],
        capabilities: { resources: {}, tools: {} },
      });
    case "resources/list":
      return complete({ ...fresh, resources: [{ uri, name: "Trace report", mimeType }] });
    case "resources/templates/list":
      return complete({ ...fresh, resourceTemplates: [] });
    case "resources/read": {
      if (params.uri !== uri) return error(-32602, `Read the trace report at ${uri}.`);
      const report = await load();
      if (!report) return error(-32603, busy);
      const text = JSON.stringify(report);
      return complete({ ...fresh, contents: [{ uri, mimeType, text }] });
    }
    case "tools/list":
      return complete({ ...fresh, tools });
    case "tools/call": {
      const tool = tools.find(({ name }) => name === params.name);
      const { arguments: args = {} } = params;
      if (!tool || !object(args))
        return error(-32602, "Call a listed trace tool with an object of arguments.");
      const select = query(tool, args);
      if (!select)
        return failed(
          `Check the arguments for ${tool.name} against its input schema in tools/list.`,
        );
      try {
        const report = await load();
        if (!report) return failed(busy);
        const structuredContent = select(report);
        return complete({
          structuredContent,
          content: [{ type: "text", text: JSON.stringify(structuredContent) }],
        });
      } catch {
        return failed(badReport);
      }
    }
    default:
      return error(-32601, "Choose a trace method advertised by server/discover.");
  }
}

function stdout(line: string) {
  return new Promise<void>((resolve, reject) => {
    process.stdout.write(line, (cause) => (cause ? reject(cause) : resolve()));
  });
}

/** Serve a read-only trace over MCP 2026-07-28 until standard input closes. Each resource
 * read or tool call checks a fresh version 1 report of at most 128 KiB and 2048 rows.
 * Return the report itself or a promise for it. The server starts at most four reads at a
 * time and 32 per second. A read has five seconds to finish. A failed write stops
 * the server and rejects the returned promise.
 * Use public names of 1 to 128 letters, digits, dots, underscores, colons, @ or hyphens.
 * See [the summary request](debugging.md#share-a-report-over-mcp) for the required metadata.
 * @example
 * const report = { version: 1, evicted: 0, rows: [] };
 * await serveTrace(() => report);
 */
export async function serveTrace(
  read: () => unknown,
  io?: {
    /** Supply newline-delimited UTF-8 messages instead of standard input. */
    readonly input: AsyncIterable<Uint8Array>;
    /** Write one JSON-RPC reply including its newline. Resolve when ready for more. */
    readonly write: (line: string) => void | Promise<void>;
    /** Use this clock for incomplete messages and read deadlines. */
    readonly clock?: Clock;
  },
): Promise<void> {
  const input: AsyncIterable<Uint8Array> = io?.input ?? process.stdin;
  const write = io?.write ?? stdout;
  const clock = io?.clock ?? defaults;
  const pending = new Map<Id, { cancel: Stop; done: Promise<void>; writing: boolean }>();
  // Cancelling a request does not abort a read owned by the caller. Count it until it settles.
  let active = 0;
  const starts: number[] = [];
  async function load() {
    const now = clock.now();
    if (active === 4) return;
    // A clock rollback must not reopen slots or block reads until the old time returns.
    for (let i = starts.length - 1; i >= 0 && starts[i]! > now; i--) starts[i] = now;
    if (starts.length === 32) {
      if (now - starts[0]! < 1000) return;
      starts.shift();
    }
    starts.push(now);
    active++;
    try {
      // Awaiting an unchecked report would invoke an arbitrary getter named `then`.
      const value = read();
      return checkedReport(value instanceof Promise ? await value : value);
    } finally {
      active--;
    }
  }
  let closed = false;
  let failure: unknown;
  let interrupt: Stop | undefined;
  let writing = Promise.resolve();
  let parsing: Promise<void> | undefined;
  let queued = 0;
  function close(cause: unknown) {
    if (closed) return;
    closed = true;
    failure = cause;
    for (const job of pending.values()) job.cancel();
    interrupt?.();
    if (!io) process.stdin.destroy();
  }
  function send(id: Id | undefined, reply: object, begin?: () => boolean) {
    queued++;
    writing = writing
      .then(() => {
        if (closed || (begin && !begin())) return;
        let line = JSON.stringify({ jsonrpc: "2.0", id, ...reply }) + "\n";
        if (Buffer.byteLength(line) > 256 * 1024)
          line = JSON.stringify({ jsonrpc: "2.0", id, ...unreadable }) + "\n";
        return write(line);
      })
      .catch(close)
      .finally(() => queued--);
  }
  const decoder = new TextDecoder("utf-8", { fatal: true });
  function receive(bytes: Uint8Array) {
    let message: unknown;
    try {
      message = JSON.parse(decoder.decode(bytes));
    } catch {
      return send(undefined, malformed);
    }
    if (!object(message)) return send(undefined, invalid);
    const { id, method, params } = message;
    if (
      message.jsonrpc !== "2.0" ||
      typeof method !== "string" ||
      Object.keys(message).some((key) => !["jsonrpc", "method", "id", "params"].includes(key))
    )
      return send(validId(id) ? id : undefined, invalid);
    if (id === undefined) {
      if (method === "notifications/cancelled" && object(params) && validId(params.requestId))
        pending.get(params.requestId)?.cancel();
      return;
    }
    if (!validId(id)) return send(undefined, invalid);
    // A client can receive the line and reuse its id before the write promise settles.
    if (pending.get(id)?.writing === false) return send(id, invalid);
    if (pending.size === 4)
      return send(
        id,
        error(-32603, "Wait for a pending trace reply before retrying this request."),
      );

    // Keep reading cancellations while a report or a previous write is pending.
    const due = clock.now() + 5000;
    const late = error(
      -32603,
      "The trace request took too long. Check the report reader and retry.",
    );
    let cancelled = false;
    let cancel!: Stop, stop: Stop;
    const timeout = new Promise<object>((resolve) => {
      stop = clock.after(5000, () => resolve(late));
      cancel = () => {
        cancelled = true;
        resolve(unreadable);
      };
    });
    const done: Promise<void> = Promise.race([
      respond(method, params, load).catch(() => unreadable),
      timeout,
    ])
      .then(async (reply) => {
        stop();
        // Leave replies cancellable until the writer is free and the input chunk is parsed.
        while (!cancelled && (parsing || queued)) await (parsing ?? writing);
        if (cancelled) return;
        send(id, clock.now() >= due ? late : reply, () => {
          if (cancelled) return false;
          job.writing = true;
          return true;
        });
        await writing;
      })
      .finally(() => {
        if (pending.get(id) === job) pending.delete(id);
      });
    const job = { cancel, done, writing: false };
    pending.set(id, job);
  }

  const buffer = new Uint8Array(64 * 1024);
  let used = 0,
    deadline = Infinity,
    discard = false;
  let clear: Stop | undefined;
  function expire() {
    clear?.();
    clear = undefined;
    discard = true;
    used = 0;
    return send(undefined, malformed);
  }
  const iterator = input[Symbol.asyncIterator]();
  if (!io) process.stdout.on("error", close);
  try {
    while (!closed) {
      // A broken pipe must wake a server blocked waiting for the next chunk.
      const broken = new Promise<undefined>((resolve) => {
        interrupt = () => resolve(undefined);
      });
      const next = await Promise.race([iterator.next(), broken]);
      interrupt = undefined;
      if (!next || next.done || closed) break;
      const chunk = next.value;
      let start = 0;
      let resume: Stop | undefined;
      while (start < chunk.length && !closed) {
        // Limit immediate errors too. While they drain, hold request results until all
        // cancellations already in this chunk have had a chance to run.
        if (queued >= 4) {
          parsing ??= new Promise<void>((resolve) => {
            resume = resolve;
          });
          await writing;
          if (closed) break;
        }
        const newline = chunk.indexOf(10, start);
        const end = newline < 0 ? chunk.length : newline;
        const length = end - start;
        if (!discard && (used + length > buffer.length || clock.now() >= deadline)) expire();
        if (!discard) {
          buffer.set(chunk.subarray(start, end), used);
          used += length;
          if (newline < 0 && !clear) {
            deadline = clock.now() + 5000;
            clear = clock.after(5000, expire);
          }
        }
        if (newline < 0) break;
        clear?.();
        clear = undefined;
        deadline = Infinity;
        if (!discard) receive(buffer.subarray(0, used));
        discard = false;
        used = 0;
        start = newline + 1;
      }
      parsing = undefined;
      resume?.();
    }
    if (used && !closed) expire();
    await Promise.all([...pending.values()].map((job) => job.done));
    await writing;
    if (closed) throw failure;
  } finally {
    clear?.();
    if (closed) void iterator.return?.().catch(() => {});
    else {
      closed = true;
      for (const job of pending.values()) job.cancel();
    }
    if (!io) process.stdout.off("error", close);
  }
}
