import type { Connection, Health } from "eventradio";

/** One sentence about the connection, or nothing when all is well. */
export function describe(connection: Connection | undefined, renewing: boolean) {
  if (renewing) return "Renewing your login.";
  switch (connection?.phase) {
    case undefined:
    case "open":
    case "idle":
      return "";
    case "connecting":
    case "rebuilding":
      return connection.ready ? "Reconnecting." : "Connecting.";
    case "waiting":
      return "Connection lost. Trying again shortly.";
    case "offline":
      return "You are offline. Messages will catch up when the network returns.";
    case "paused":
      return "Paused while the app is in the background.";
    case "refused":
      return "The server refused this connection. Sign out and sign in again.";
    case "ended":
      return "This session has ended.";
  }
}

/** What to say above data that may be old or incomplete. */
export function age(health: Health | undefined) {
  if (health?.phase === "refused") return "You cannot read this room.";
  if (health?.freshness === "current") return "";
  if (health?.freshness !== "stale") return "Loading.";
  return health.phase === "recovering" ? "Catching up." : "Newer messages may be missing.";
}
