import { describe, reasons } from "./decisions.js";
import type { Report, Row } from "./trace.js";

/** Limit both file reads and reconstructed JSON to 128 KiB.
 * @example
 * const capacity = reportBytes + 1;
 */
export const reportBytes = 128 * 1024;
/** Describe an invalid export without quoting the path or data.
 * @example
 * const problem = new Error(badReport);
 */
export const badReport =
  "The trace report could not be read. Choose a version 1 JSON report of at most 128 KiB and 2048 rows with plain source and event names.";

/** Distinguish a JSON object from an array or a scalar.
 * @example
 * const valid = object({});
 */
export function object(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function integer(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function ordinal(value: unknown): value is number {
  return integer(value) && value > 0 && value <= 0xffff_ffff;
}

const namePattern = /^[\p{L}\p{N}_.@:-]{1,128}$/u;
function name(value: unknown): value is string {
  return typeof value === "string" && namePattern.test(value);
}
function code(value: unknown): value is Row["code"] {
  return typeof value === "string" && Object.hasOwn(reasons, value);
}

// Read only data properties. In particular, never serialize an object supplied by the caller.
function fields(value: unknown, allowed: string[]) {
  if (!object(value)) throw new TypeError(badReport);
  const copy = Object.create(null) as Record<string, unknown>;
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string" || !allowed.includes(key)) throw new TypeError(badReport);
    const field = Object.getOwnPropertyDescriptor(value, key);
    if (!field?.enumerable || field.value === undefined) throw new TypeError(badReport);
    copy[key] = field.value;
  }
  return copy;
}

/** Check the shape and bounds before returning a detached copy.
 * @example
 * const empty = checkedReport({ version: 1, evicted: 0, rows: [] });
 */
export function checkedReport(value: unknown): Report {
  const { version, evicted, rows } = fields(value, ["version", "evicted", "rows"]);
  if (
    version !== 1 ||
    !integer(evicted) ||
    !Array.isArray(rows) ||
    rows.length > 2048 ||
    Reflect.ownKeys(rows).length !== rows.length + 1
  )
    throw new TypeError(badReport);
  const copy: Row[] = [];
  let last = 0,
    time = 0;
  for (let i = 0; i < rows.length; i++) {
    const row = Object.getOwnPropertyDescriptor(rows, i);
    if (!row?.enumerable) throw new TypeError(badReport);
    const {
      n,
      ms,
      source,
      code: decision,
      event,
      channel,
      distance,
    } = fields(row.value, ["n", "ms", "source", "code", "event", "channel", "distance"]);
    if (
      !integer(n) ||
      n <= last ||
      !integer(ms) ||
      ms < time ||
      !name(source) ||
      !code(decision) ||
      (event !== undefined && !name(event)) ||
      (channel !== undefined && !ordinal(channel)) ||
      (distance !== undefined && (decision !== "gap" || !integer(distance)))
    )
      throw new TypeError(badReport);
    last = n;
    time = ms;
    copy.push({
      n,
      ms,
      source,
      code: decision,
      ...(event !== undefined && { event }),
      ...(channel !== undefined && { channel }),
      ...(distance !== undefined && { distance }),
    });
  }
  const report = { version, evicted, rows: copy } as const;
  if (Buffer.byteLength(JSON.stringify(report)) > reportBytes) throw new TypeError(badReport);
  return report;
}

const offset = { type: "integer", minimum: 0, maximum: Number.MAX_SAFE_INTEGER };
const after = {
  ...offset,
  description: "Return rows after this row number. Use nextAfter for another page.",
};
function tool(name: string, description: string, properties: object, required: string[] = []) {
  return {
    name,
    description,
    annotations: { readOnlyHint: true, openWorldHint: false },
    inputSchema: { type: "object", properties, required, additionalProperties: false },
  };
}

/** Describe the read-only questions a client can ask about retained rows.
 * @example
 * const names = tools.map(tool => tool.name);
 */
export const tools = [
  tool("summary", "Count decisions in retained history, not live status or missed messages.", {}),
  tool(
    "find",
    "Find retained decisions by source, code and inclusive elapsed time in milliseconds.",
    {
      source: { type: "string", pattern: namePattern.source },
      code: { type: "string", enum: Object.keys(reasons) },
      fromMs: offset,
      toMs: offset,
      after,
    },
  ),
  tool(
    "explain",
    "Explain one channel in order, with its source decisions marked as context.",
    {
      channel: { ...offset, minimum: 1, maximum: 0xffff_ffff },
      after,
    },
    ["channel"],
  ),
];

/** Validate the arguments before reading the report. Return nothing for invalid inputs.
 * @example
 * const summarize = query(tools[0]!, {});
 */
export function query(tool: (typeof tools)[number], args: Record<string, unknown>) {
  if (Object.keys(args).some((key) => !Object.hasOwn(tool.inputSchema.properties, key))) return;
  if (tool.name === "summary")
    return ({ evicted, rows }: Report) => {
      const counts: Partial<Record<Row["code"], number>> = {};
      for (const row of rows) counts[row.code] = (counts[row.code] ?? 0) + 1;
      return { retained: rows.length, evicted, counts };
    };
  const {
    source,
    code: decision,
    fromMs = 0,
    toMs = Number.MAX_SAFE_INTEGER,
    channel,
    after = 0,
  } = args;
  if (
    !integer(after) ||
    !integer(fromMs) ||
    !integer(toMs) ||
    fromMs > toMs ||
    (source !== undefined && !name(source)) ||
    (decision !== undefined && !code(decision)) ||
    (tool.name === "explain" && !ordinal(channel))
  )
    return;
  return (report: Report) => {
    const rows: (Row & { scope?: "source" | "channel"; explanation?: string })[] = [];
    // Look up the source before pagination. A refusal can follow the last channel row.
    const context =
      channel === undefined ? source : report.rows.find((row) => row.channel === channel)?.source;
    if (channel !== undefined && !context) return { evicted: report.evicted, rows };
    let nextAfter: number | undefined;
    for (const row of report.rows) {
      const sourceOnly = row.channel === undefined && row.event === undefined;
      if (
        row.n <= after ||
        row.ms < fromMs ||
        row.ms > toMs ||
        (context !== undefined && context !== row.source) ||
        (decision !== undefined && decision !== row.code) ||
        (channel !== undefined && row.channel !== channel && !sourceOnly)
      )
        continue;
      if (rows.length === 64) {
        nextAfter = rows.at(-1)!.n;
        break;
      }
      if (channel === undefined) rows.push(row);
      else
        rows.push({
          ...row,
          scope: sourceOnly ? "source" : "channel",
          explanation: describe(row),
        });
    }
    return { evicted: report.evicted, rows, nextAfter };
  };
}
