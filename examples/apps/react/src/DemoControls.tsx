import { useStatus } from "eventradio/react";
import { useState } from "react";
import type { Live } from "./live.js";
import type { Grant } from "./sessions.js";

const controls = [
  ["New order", "order"],
  ["Add funds", "funds"],
  ["Toggle rush handling", "rush"],
  ["Expire my access", "expire"],
  ["End my session", "revoke"],
  ["Cut the line for 8 seconds", "outage"],
] as const;

export function DemoControls({ grant, live }: { grant: Grant; live: Live }) {
  const { ready } = useStatus(live.status.board);
  // Even a late failure belongs to the connection on which the action started.
  const [failedAt, setFailedAt] = useState<number>();
  async function run(action: string) {
    setFailedAt(undefined);
    try {
      const response = await grant.api(`/api/demo/${action}`, { method: "POST" });
      if (!response.ok && response.status !== 401) throw new Error();
      // Ending the session shows as soon as the next connection is turned down.
    } catch {
      setFailedAt(ready);
    }
  }
  return (
    <section aria-labelledby="demo-title" className="demo">
      <h2 id="demo-title">Demo controls</h2>
      <p className="hint">
        These stand in for colleagues, the clock and the network. To see the background pause, leave
        this tab for 15 seconds.
      </p>
      <div className="actions">
        {controls.map(([label, action]) => (
          <button key={action} type="button" onClick={() => void run(action)}>
            {label}
          </button>
        ))}
      </div>
      {failedAt === ready && <p role="alert">The server cannot be reached right now.</p>}
    </section>
  );
}
