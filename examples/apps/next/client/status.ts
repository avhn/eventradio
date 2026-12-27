import type { Connection, Health } from "eventradio";

export interface Notice {
  readonly tone: "good" | "wait" | "stop";
  readonly text: string;
}

/** One sentence about how far the screen can be trusted right now. */
export function describe(
  connection: Connection,
  inbox: Health,
  { expired, loaded }: { expired: boolean; loaded: boolean },
): Notice {
  if (expired)
    return { tone: "stop", text: "Your sign-in expired. These messages may be out of date." };
  if (connection.phase === "paused")
    return { tone: "wait", text: "Paused while the page was in the background." };
  if (connection.phase === "waiting" || connection.phase === "offline")
    return {
      tone: "wait",
      text: loaded
        ? "Connection lost. Showing the last messages received. Trying again."
        : "The server cannot be reached. Trying again.",
    };
  if (!loaded && inbox.phase === "recovering")
    return { tone: "wait", text: "Waiting for the inbox. Failed requests retry automatically." };
  if (inbox.freshness === "current") return { tone: "good", text: "Up to date." };
  if (loaded && inbox.freshness === "stale")
    return { tone: "wait", text: "Catching up on missed messages." };
  return { tone: "wait", text: "Connecting." };
}
