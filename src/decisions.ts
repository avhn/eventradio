import type { Row } from "./trace.js";

/** Use the same vocabulary in the panel and when reading an exported report.
 * @example
 * const opened = reasons.open;
 */
export const reasons = {
  attempt: "The source tried to connect.",
  open: "The connection opened.",
  down: "The connection or opening attempt ended.",
  retry: "The source scheduled another attempt.",
  refused: "A permanent refusal stopped retries.",
  rebuild: "The source planned a new connection.",
  join: "The client asked for this channel.",
  joined: "The client joined the channel.",
  leave: "The client released this channel.",
  loss: "Coverage broke. The number of missed events is unknown.",
  gap: "The next position revealed a gap in the sequence.",
  buffer: "The channel held an event for later.",
  duplicate: "The channel skipped a repeated or older event.",
  replay: "The channel requested a replay.",
  expired: "The requested history was no longer available.",
  snapshot: "The channel requested a snapshot.",
  restored: "The channel restored a snapshot.",
  accept: "The channel accepted an event.",
  current: "The channel had evidence of a complete value at this point.",
  hint: "A hint arrived without proving the value current.",
  refresh: "The client requested a refresh.",
  overflow: "Pending work reached a limit.",
  pause: "The client paused.",
  resume: "The client resumed.",
  wake: "The client checked the connection after waking.",
  error: "The client reported a problem.",
  end: "The session ended.",
} satisfies Record<Row["code"], string>;

/** A retry concerns either a channel or its entire source.
 * @example
 * const text = describe({ code: "retry" });
 */
export function describe({ code, channel }: Pick<Row, "code" | "channel">) {
  return code === "retry" && channel !== undefined
    ? "The channel scheduled another attempt."
    : reasons[code];
}
