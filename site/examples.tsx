import { useEffect, useState, type ReactNode } from "react";
import { createClient, type Health, type Stop } from "eventradio";
import { push } from "eventradio/push";
import type { orders } from "./orders.js";

function Result({
  input,
  output,
  children,
}: {
  input: [string, number];
  output: [string, number];
  children: ReactNode;
}) {
  return (
    <div className="result" role="status" aria-atomic="true">
      <dl>
        {[input, output].map(([label, count]) => (
          <div key={label}>
            <dt>{label}</dt>
            <dd>{count}</dd>
          </div>
        ))}
      </dl>
      <p>{children}</p>
    </div>
  );
}

let login = 0;

/** Deliver two copies of each hint to a real push source in this tab.
 * @example
 * const example = <Push />;
 */
export function Push() {
  const [send, setSend] = useState<Stop>();
  const [arrivals, setArrivals] = useState(0);
  const [calls, setCalls] = useState(0);
  const [last, setLast] = useState<string>();
  const [freshness, setFreshness] = useState<Health["freshness"]>();
  useEffect(() => {
    const audience = `login_${++login}`;
    let next = 0;
    const alerts = push(
      (receive) => {
        function twice() {
          const hint = { audience, id: `D${++next}` };
          for (let i = 0; i < 2; i++) {
            setArrivals((count) => count + 1);
            receive(hint);
          }
        }
        setSend(() => twice);
        return () => setSend(undefined);
      },
      { audience },
    );
    const live = createClient({ alerts });
    const { hint } = live.events.alerts;
    hint.status.subscribe(() => setFreshness(hint.status.getSnapshot().freshness));
    hint.on(({ id }) => {
      setCalls((count) => count + 1);
      setLast(id);
    });
    return live.end;
  }, []);
  return (
    <div className="panels exercise">
      <section>
        <h2>One push arrives twice</h2>
        <p>
          Each click sends a new <a href="./recipes.html#push-hints">push hint</a> twice in this
          tab. The session ignores the repeat. A hint alone cannot prove the data is current.
        </p>
        <button className="primary" onClick={send} aria-disabled={!send}>
          Send push twice
        </button>
      </section>
      <Result input={["Pushes received", arrivals]} output={["Listener calls", calls]}>
        {last ? (
          <>
            The listener heard <b>{last}</b>. Freshness:{" "}
            <span data-state={freshness}>{freshness}</span>.
          </>
        ) : (
          "No hint has reached the listener."
        )}
      </Result>
    </div>
  );
}

/** Open an active TanStack Query only for this example.
 * @example
 * const example = <Refetch />;
 */
export function Refetch() {
  const [feed, setFeed] = useState<ReturnType<typeof orders>>();
  const [failed, setFailed] = useState(false);
  const [events, setEvents] = useState(0);
  const [result, setResult] = useState<{ count: number; refetches: number }>();
  useEffect(() => {
    let closed = false;
    let stop: Stop | undefined;
    void import("./orders.js").then(
      ({ orders }) => {
        if (closed) return;
        const list = orders(setEvents, (count, refetches) => setResult({ count, refetches }));
        stop = list.stop;
        setFeed(list);
      },
      () => {
        if (!closed) setFailed(true);
      },
    );
    return () => {
      closed = true;
      stop?.();
    };
  }, []);
  let detail: ReactNode = "Loading the query example.";
  if (failed) detail = "Could not load the query example. Reload the page to try again.";
  else if (result)
    detail = (
      <>
        The cache holds <b>{result.count} orders</b>.{" "}
        {events !== result.count && "Waiting for the next read."}
      </>
    );
  else if (feed) detail = "Waiting for the first read.";
  return (
    <div className="panels exercise">
      <section>
        <h2>Many events, one refetch</h2>
        <p>
          Each event adds an order. The first starts a 500&nbsp;ms wait. Then{" "}
          <a href="./recipes.html#refreshing-a-tanstack-query-key">TanStack Query</a> reads the new
          total from the server in this tab.
        </p>
        <button
          className="primary"
          onClick={result ? feed?.send : undefined}
          aria-disabled={!result}
        >
          Send 10 events
        </button>
      </section>
      <Result input={["Events delivered", events]} output={["Refetches", result?.refetches ?? 0]}>
        {detail}
      </Result>
    </div>
  );
}
