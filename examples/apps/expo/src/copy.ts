import type { Connection } from "eventradio";

export type Tone = "ok" | "busy" | "warn";

/** What the user reads about the connection. */
export function connectionText(
  { phase, retryAt }: Connection,
  now: number,
): { readonly tone: Tone; readonly text: string } {
  switch (phase) {
    case "open":
      return { tone: "ok", text: "Live" };
    case "idle":
    case "connecting":
      return { tone: "busy", text: "Connecting" };
    case "rebuilding":
      return { tone: "busy", text: "Updating the connection" };
    case "waiting": {
      const seconds = retryAt === null ? 0 : Math.ceil((retryAt - now) / 1000);
      const when = seconds > 1 ? ` in ${seconds} s` : "";
      return { tone: "warn", text: `Connection lost. Trying again${when}. Prices are last known.` };
    }
    case "offline":
      return { tone: "warn", text: "Offline. Prices are last known." };
    case "paused":
      return { tone: "warn", text: "Paused in the background. Prices are last known." };
    case "refused":
    case "ended":
      return { tone: "warn", text: "Disconnected" };
  }
}

export const money = (amount: number) => amount.toFixed(2);
