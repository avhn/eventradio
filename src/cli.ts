#!/usr/bin/env node
import { constants, open } from "node:fs/promises";
import { createClient, keyed, type Problem } from "./index.js";
import { serveTrace } from "./mcp.js";
import { badReport, checkedReport, reportBytes } from "./mcp-report.js";
import { sse } from "./sse.js";
import { channels, webSocket } from "./websocket.js";

const help = `Usage: eventradio listen URL [options]
       eventradio mcp report.json

Use ws: or wss: for WebSocket messages and http: or https: for server-sent events.
  --join EVENT[:KEY]   Join one WebSocket channel, for example quote:NOVA.
                       The server must confirm the join id before sending data.
                       Without a join, print each WebSocket message as text.
                       For SSE, select an event by name (default: message).
  --header NAME:VALUE  Add a request header. Repeat for more headers.
  --json               Write one JSON object per event with event, optional key and data.
  --count N            Stop after N events.
  --timeout MS         Stop after this many milliseconds, including connection time.
  --help               Show this help.

The mcp command serves one local trace file over standard input and output.
Use a version 1 report of at most 128 KiB and 2048 rows. Each question reads it again.
Exit codes: 0 success, 1 file or stream failure, 2 usage error, 124 timeout, 130 interrupt.`;

async function readReport(path: string) {
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size > reportBytes) throw new Error(badReport);
    // Read one byte beyond the limit in case the file grew after stat.
    const bytes = new Uint8Array(reportBytes + 1);
    let used = 0;
    for (;;) {
      const { bytesRead } = await file.read(bytes, used, bytes.length - used);
      if (!bytesRead) break;
      used += bytesRead;
      if (used > reportBytes) throw new Error(badReport);
    }
    const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, used));
    // A report contains only the report object, its rows array and flat row objects.
    let depth = 0,
      quoted = false,
      keys = 0;
    for (let i = 0; i < text.length; i++) {
      const c = text[i];
      if (quoted && c === "\\") i++;
      else if (c === '"') quoted = !quoted;
      else if (!quoted) {
        if ((c === "[" || c === "{") && ++depth > 3) throw new Error(badReport);
        if (c === "]" || c === "}") depth--;
        if (c === ":") keys++;
      }
    }
    // JSON.parse keeps only the last occurrence of a repeated key.
    const result: unknown = JSON.parse(text, (_, value: unknown) => {
      if (value && typeof value === "object" && !Array.isArray(value))
        keys -= Object.keys(value).length;
      return value;
    });
    if (keys) throw new Error(badReport);
    return result;
  } finally {
    await file.close();
  }
}

function options(address: string, args: string[]) {
  const url = new URL(address);
  const socket = url.protocol === "ws:" || url.protocol === "wss:";
  if (
    (!socket && url.protocol !== "http:" && url.protocol !== "https:") ||
    url.username ||
    url.password ||
    url.hash
  )
    return;
  const headers = new Headers();
  let join: string | undefined,
    json = false,
    count = Infinity,
    timeout = 0;
  for (let i = 0; i < args.length; i++) {
    const flag = args[i];
    if (flag === "--json" && !json) {
      json = true;
      continue;
    }
    const value = args[++i];
    if (!value || value.startsWith("--")) return;
    if (flag === "--header") {
      const colon = value.indexOf(":");
      if (colon <= 0 || !value.slice(colon + 1).trim()) return;
      const name = value.slice(0, colon);
      if (
        /^(host|connection|upgrade|content-length|transfer-encoding|sec-websocket-.+)$/i.test(
          name,
        ) ||
        (!socket && /^(accept|last-event-id)$/i.test(name))
      )
        return;
      headers.append(name, value.slice(colon + 1));
    } else if (flag === "--join" && !join) join = value;
    else if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(Number(value))) return;
    else if (flag === "--count" && count === Infinity) count = Number(value);
    else if (flag === "--timeout" && !timeout && Number(value) < 2 ** 31) timeout = Number(value);
    else return;
  }
  const split = socket ? (join?.indexOf(":") ?? -1) : -1;
  const event = split < 0 ? (join ?? "message") : join!.slice(0, split);
  const key = split < 0 ? undefined : join!.slice(split + 1);
  if (!event || key === "" || /[\r\n]/.test(join ?? "")) return;
  return {
    url,
    socket,
    headers: Object.fromEntries(headers),
    join,
    event,
    key,
    json,
    count,
    timeout,
  };
}

type Options = NonNullable<ReturnType<typeof options>>;

function feed(
  { url, socket, headers, join, event, key }: Options,
  classify: (status: number) => "retry" | "refused",
) {
  const decode = (value: unknown) => value;
  const events = { [event]: decode };
  if (!socket)
    return sse(() => ({ url: url.href, headers }), events, {
      classify,
      // Do not forward custom headers to a redirect target.
      fetch: (input, init) => fetch(input, { ...init, redirect: "error" }),
    });
  // Node and Bun accept request headers, unlike the browser constructor in lib.dom.
  const Socket = WebSocket as typeof WebSocket &
    (new (url: string, options: { headers: Record<string, string> }) => WebSocket);
  const make = (address: string) => new Socket(address, { headers });
  if (!join)
    return webSocket(url.href, events, {
      make,
      protocol: {
        read: (frame) => ({
          event,
          data: typeof frame === "string" ? frame : new TextDecoder().decode(frame),
        }),
      },
    });
  const match = { make, protocol: channels };
  return key === undefined
    ? webSocket(url.href, events, match)
    : webSocket(url.href, { [event]: keyed(decode) }, match);
}

function format({ url, headers, event, key, json }: Options) {
  // Match both encoded and decoded query values, and tokens without their auth scheme.
  const privateParts = [
    ...url.searchParams.values(),
    ...url.search
      .slice(1)
      .split("&")
      .map((pair) => pair.slice(pair.indexOf("=") + 1)),
    ...Object.keys(headers),
    ...Object.values(headers),
  ]
    .flatMap((part) => [part, ...part.split(/[\s,;=]+/)])
    .filter(Boolean)
    .map((part) => JSON.stringify(part).slice(1, -1).toLowerCase());
  function hidden(text: string) {
    const lower = text.toLowerCase();
    return (
      /(?:bearer|authorization|cookie|headers?|token|password|secret|api[_-]?key)\b/.test(lower) ||
      privateParts.some((part) => lower.includes(part))
    );
  }
  // Check values separately. A short header value can match a field name like `data`.
  const route = (name: string) => (hidden(JSON.stringify(name)) ? "[redacted]" : name);
  const label = route(event);
  const group = key && route(key);
  function line(data: unknown) {
    const text = JSON.stringify(data);
    const redact = hidden(text);
    if (json)
      return JSON.stringify({ event: label, key: group, data: redact ? "[redacted]" : data });
    if (redact) return "[redacted]";
    return typeof data === "string" ? text.slice(1, -1).replace(/\\(["\\])/g, "$1") : text;
  }
  // Standard error is plain terminal text, not a JSON string.
  const safe = /^[\p{L}\p{N}_.@-]{1,128}$/u.test(label) ? label : "[redacted]";
  return { line, where: `listen.${safe}` };
}

// Escape the finished line so redaction still sees the original text. JSON already escapes C0.
function terminal(text: string) {
  return text.replace(
    /[\x7f-\x9f\u2028\u2029\p{Bidi_Control}]/gu,
    (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );
}

function listen(config: Options) {
  const { event, key, count, timeout } = config;
  const { line, where } = format(config);
  let status: number | undefined;
  const source = feed(config, (http) => {
    status = http;
    return http === 401 || http === 403 ? "refused" : "retry";
  });
  function reason(code: Problem["code"]) {
    if (status !== undefined)
      return `The SSE server returned HTTP ${status} for ${where}. Check the address and permissions.`;
    if (!config.socket && code === "decode")
      return `The SSE response for ${where} was invalid. Serve text/event-stream with valid event IDs.`;
    if (config.socket && code === "refused")
      return `The WebSocket server denied the join for ${where}. Check the event name and permissions.`;
    if (config.socket && config.join && code === "loss")
      return `The WebSocket sent ${where} too soon. Confirm the join id before sending data.`;
    return `The stream for ${where} failed. Check the address, credentials and event name.`;
  }
  const client = createClient(
    { listen: source },
    { onError: ({ code }) => finish(1, reason(code)) },
  );
  const due = timeout ? client.clock.now() + timeout : Infinity;
  const alarm = timeout ? client.clock.after(timeout, expired) : undefined;
  let seen = 0,
    pending = 0;
  let outcome: number | undefined;
  function expired() {
    finish(124, `The deadline for ${where} passed. Check the stream or increase --timeout.`);
  }
  function interrupt() {
    finish(130);
  }
  function broken() {
    if (outcome === 0) outcome = process.exitCode = 1;
    else finish(1);
  }
  function flushed(error?: Error | null) {
    pending--;
    if (error) broken();
    else if (!pending && outcome === 0) process.exitCode = 0;
  }
  function finish(code: number, message?: string) {
    if (outcome !== undefined) return;
    outcome = code;
    alarm?.();
    process.off("SIGINT", interrupt);
    // Stop input now, but only report success after every output write completes.
    process.exitCode = code || Number(pending > 0);
    client.end();
    if (message) console.error(message);
    // A peer need not answer the close frame. Give the streams time to drain without
    // keeping an otherwise finished command alive.
    setTimeout(() => process.exit(), 500).unref();
  }
  process.once("SIGINT", interrupt);
  process.stdout.on("error", broken);
  const stream = client.status.listen;
  stream.subscribe(() => {
    // A permanent transport error is reported just after the terminal status.
    if (stream.getSnapshot().phase === "ended")
      queueMicrotask(() => {
        if (count !== Infinity && seen < count)
          finish(1, `The stream for ${where} ended before reaching --count.`);
        else finish(0);
      });
  });
  const handle = client.events.listen[event]!;
  const channel = typeof handle === "function" ? handle(key!) : handle;
  channel.on((data) => {
    if (client.clock.now() >= due) return expired();
    pending++;
    process.stdout.write(terminal(line(data)) + "\n", flushed);
    if (++seen === count) finish(0);
    else if (process.stdout.writableLength > 1024 * 1024)
      finish(1, `Output for ${where} is falling behind. Use a faster reader or select one event.`);
  });
}

function usage() {
  process.exitCode = 2;
  console.error("Check the eventradio command and arguments. Run eventradio --help for examples.");
}

const [command, target, ...args] = process.argv.slice(2);
if (
  command === "--help" ||
  command === "-h" ||
  target === "--help" ||
  (command === "listen" && args.includes("--help"))
)
  console.log(help);
else if (command === "mcp" && target && !args.length) {
  let problem = badReport;
  try {
    // Fail before the client connects if the developer picked the wrong file.
    checkedReport(await readReport(target));
    problem = "The trace connection failed. Restart the MCP client.";
    await serveTrace(() => readReport(target));
  } catch {
    process.exitCode = 1;
    console.error(problem);
  }
} else if (command === "listen" && target) {
  try {
    const config = options(target, args);
    if (config) listen(config);
    else usage();
  } catch {
    usage();
  }
} else usage();
