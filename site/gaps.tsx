import { useEffect, useRef, useState } from "react";
import { createClient } from "eventradio";
import { mountPanel } from "eventradio/devtools";
import { local } from "eventradio/local";
import { ordered, type Replay } from "eventradio/ordered";
import { useEvent, useStatus, useValue } from "eventradio/react";
import { createRecorder } from "eventradio/trace";

const start = 40;
type Gap = { after: number; through: number };

function orders(requested: (gap: Gap) => void) {
  let head = start;
  let simple = start;
  let batch: number[] = [];
  const placed = ordered({
    mode: "dense",
    decode: Number,
    position: (order) => order,
    snapshot: () => Promise.resolve(head),
    readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
    apply: (count) => count + 1,
    replay({ after, through, clock, signal }) {
      const gap = { after: Number(after), through: Number(through) };
      requested(gap);
      const end = head;
      // History includes the live message that exposed the gap.
      const items = batch.filter((order) => order > gap.after);
      return new Promise<Replay>((resolve) => {
        const cancel = clock.after(2000, () => resolve({ head: end, end, items }));
        signal.addEventListener("abort", cancel, { once: true });
      });
    },
  });
  const bus = local({ placed });
  const recorder = createRecorder();
  const live = createClient({ orders: bus.source }, { trace: recorder.trace });
  return {
    recorder,
    channel: live.events.orders.placed,
    end: live.end,
    drop() {
      batch = Array.from({ length: 4 }, () => ++head);
      for (const order of batch.slice(3)) {
        simple++;
        bus.raw("placed", order);
      }
      return { server: head, simple };
    },
  };
}

function Counter({ feed, gap }: { feed: ReturnType<typeof orders>; gap: Gap | undefined }) {
  const [{ server, simple }, count] = useState({ server: start, simple: start });
  const [seen, setSeen] = useState<number[]>([]);
  const total = useValue(feed.channel);
  const { freshness } = useStatus(feed.channel.status);
  useEvent(feed.channel, (order) => setSeen((last) => [...last, order]));
  const ready = freshness === "current";
  function drop() {
    if (!ready) return;
    setSeen([]);
    count(feed.drop());
  }
  return (
    <div className="panels exercise counter">
      <section>
        <h2>Recovering missing orders</h2>
        <p>
          The server in this tab sends four numbered orders. Drop the first three. A simple counter
          adds one. An <a href="./ordered.html#fill-a-gap">ordered channel</a> asks for a replay.
        </p>
        <button className="primary" onClick={drop} aria-disabled={!ready}>
          Drop 3 messages
        </button>
      </section>
      <div className="result" role="status" aria-atomic="true">
        <dl>
          <div>
            <dt>Server</dt>
            <dd>{server}</dd>
          </div>
          <div>
            <dt>Simple count</dt>
            <dd>{simple}</dd>
          </div>
          <div>
            <dt>eventradio</dt>
            <dd>{total?.state ?? "..."}</dd>
          </div>
        </dl>
        {gap ? (
          <p>
            Order {gap.through} arrived after {gap.after}. The channel requested orders{" "}
            {gap.after + 1} to {gap.through}.
          </p>
        ) : (
          <p>Both counters start with {start} orders.</p>
        )}
        <p>
          {gap && !ready && "The listener is waiting. "}
          {seen.length > 0 && <>The listener counted {seen.join(", ")}. </>}
          Freshness: <span data-state={freshness}>{freshness}</span>.
        </p>
      </div>
    </div>
  );
}

/** Compare one live message with the changes the ordered listener accepts.
 * @example
 * const example = <Gaps />;
 */
export default function Gaps() {
  const host = useRef<HTMLDivElement>(null);
  const [feed, setFeed] = useState<ReturnType<typeof orders>>();
  const [gap, setGap] = useState<Gap>();
  useEffect(() => {
    const session = orders(setGap);
    const close = mountPanel(host.current!, session.recorder);
    setFeed(session);
    return () => {
      close();
      session.end();
    };
  }, []);
  return (
    <>
      {feed && <Counter feed={feed} gap={gap} />}
      <section className="history">
        <div className="row">
          <h3>Devtools for this counter</h3>
          <a href="./debugging.html#open-the-panel">Panel guide</a>
        </div>
        <div className="trace" ref={host} />
      </section>
    </>
  );
}
