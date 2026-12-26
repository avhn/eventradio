import { lazy, Suspense, useEffect, useState, useSyncExternalStore } from "react";
import type { Channel, Connection, Store } from "eventradio";
import { useStatus, useValue } from "eventradio/react";
import { Push, Refetch } from "./examples.js";
import { listen } from "./listen.js";
import { Price } from "./price.js";
import { session, type Desk } from "./session.js";

function useStore<T>(store: Store<T>) {
  return useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
}

function Chart({ quote }: { quote: Channel<number> }) {
  const [line, draw] = useState<number[]>([]);
  useEffect(() => listen(quote, draw), [quote]);
  const min = Math.min(...line);
  const range = Math.max(0.01, Math.max(...line) - min);
  const points = line.map((price, i) => `${4 * i},${21 - (19 * (price - min)) / range}`).join(" ");
  return (
    <svg className="chart" aria-hidden="true" viewBox="0 0 92 24">
      <polyline points={points} fill="none" stroke="currentColor" strokeWidth="1.7" />
    </svg>
  );
}

function App({ desk, pinned }: { desk: Desk; pinned: boolean }) {
  const messages = useValue(desk.messages);
  const unread = useValue(desk.unread);
  const notice = useValue(desk.notice);
  const inbox = useStatus(desk.messages.status);
  const service = useStatus(desk.notice.status);
  return (
    <section className="app" aria-label="Example app">
      <div className="row">
        <h2>Market desk</h2>
        <span className="user">
          Signed in as <b>{desk.user}</b>
        </span>
      </div>
      <ul className="quotes" aria-label="Prices">
        {desk.quotes.map(({ name, quote }) => (
          <li key={name}>
            <b>{name}</b>
            <Chart quote={quote} />
            <Price quote={quote} />
          </li>
        ))}
        {pinned && (
          <li className="pinned">
            <b>Pinned NOVA</b>
            <Price quote={desk.quotes[0]!.quote} />
          </li>
        )}
      </ul>
      <div className="row activity">
        <h3>
          Activity <small>{unread ?? "..."} unread</small>
        </h3>
        <span data-state={inbox.freshness}>{inbox.freshness}</span>
      </div>
      <ul className="messages">
        {messages?.split("|").map((line) => (
          <li key={line}>{line}</li>
        ))}
      </ul>
      <div className="row service">
        <span>
          <b>Notice</b> {notice}
        </span>
        <span data-state={service.freshness}>{service.freshness}</span>
      </div>
    </section>
  );
}

// One line for each live listener. All lines of a source meet at the same mast.
function Signal({ count, open }: { count: number; open: boolean }) {
  return (
    <svg aria-hidden="true" viewBox="0 0 212 90" className="signal" data-open={open}>
      {Array.from({ length: count }, (_, i) => {
        const y = 45 + (i - (count - 1) / 2) * 13;
        return (
          <g key={i}>
            <path
              d={`M 8 ${y} H 24 C 82 ${y}, 64 45, 124 45 H 141`}
              stroke="currentColor"
              fill="none"
              strokeWidth="1.6"
            />
            <circle cx="6" cy={y} r="4" fill="currentColor" />
          </g>
        );
      })}
      <g fill="currentColor">
        <circle cx="177" cy="22" r="6.5" />
        <rect x="173" y="33" width="8" height="40" rx="4" />
        {[
          [-28, 16],
          [-16, 34],
          [8, 34],
          [20, 16],
        ].map(([x, h]) => (
          <rect
            key={x}
            x={177 + x!}
            y={open ? 45 - h! / 2 : 41}
            width="8"
            height={open ? h : 8}
            rx="4"
          />
        ))}
      </g>
    </svg>
  );
}

function Phase({ connection }: { connection: Connection }) {
  const { phase, retryAt } = connection;
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    if (retryAt === null) return;
    const interval = setInterval(() => setNow(Date.now()), 250);
    return () => clearInterval(interval);
  }, [retryAt]);
  const seconds = retryAt === null ? 0 : Math.max(0, Math.ceil((retryAt - now) / 1000));
  return <span data-state={phase}>{seconds ? `retry in ${seconds}s` : phase}</span>;
}

function Link({
  name,
  count,
  status,
  resume,
}: {
  name: string;
  count: number;
  status: Connection;
  resume: boolean;
}) {
  return (
    <div className="link">
      <div>
        <b>{count}</b> listeners
      </div>
      <Signal count={count} open={status.phase === "open"} />
      <div>
        <b>{name}</b>
        <Phase key={status.retryAt} connection={status} />
        {resume && <small>Opens: {status.ready}</small>}
      </div>
    </div>
  );
}

function Radio({
  desk,
  prices,
  inbox,
  resume,
}: {
  desk: Desk;
  prices: Connection;
  inbox: Connection;
  resume: boolean;
}) {
  const quotes = useStore(desk.priceCount);
  const messages = useStore(desk.inboxCount);
  const open = Number(prices.phase === "open") + Number(inbox.phase === "open");
  return (
    <section className="radio" aria-label="Connections">
      <h2>
        {quotes + messages} listeners, {open} open {open === 1 ? "connection" : "connections"}
      </h2>
      <Link name="WebSocket" count={quotes} status={prices} resume={resume} />
      <Link name="SSE" count={messages} status={inbox} resume={resume} />
      <p>The server runs in this tab. No data leaves the page.</p>
    </section>
  );
}

function Log({ desk }: { desk: Desk }) {
  const [last, previous] = useStore(desk.log);
  return (
    <div className="log">
      <b>Log</b>
      <div>
        <p role="status">{last}</p>
        {previous && <p>Before: {previous}</p>}
      </div>
    </div>
  );
}

function Market({
  desk,
  resume,
  switchUser,
}: {
  desk: Desk;
  resume: boolean;
  switchUser: () => void;
}) {
  const [pinned, pin] = useState(false);
  const { live, peer, write } = desk;
  const prices = useStatus(live.status.prices);
  const inbox = useStatus(live.status.inbox);
  const paused = prices.phase === "paused";
  const ready = prices.phase === "open";
  const toggle = paused ? live.resume : live.pause;
  return (
    <>
      {resume ? (
        <div className="resume">
          <button className="primary" onClick={toggle}>
            {paused ? "Return to page" : "Send to background"}
          </button>
          <p>
            {paused ? (
              "Both feeds are paused. Return to see each one open again with the same listeners."
            ) : (
              <>
                Switch to another tab and back, or simulate it here. This desk{" "}
                <a href="./api.html#page">pauses when hidden</a>.
              </>
            )}
          </p>
        </div>
      ) : (
        <div className="controls" role="group" aria-label="Try a change">
          <button
            className="primary"
            aria-disabled={!ready}
            onClick={() => {
              if (!ready) return;
              peer.drop();
              write("Lost the WebSocket. Prices are stale.");
            }}
          >
            Drop WebSocket
          </button>
          <button
            aria-disabled={!ready || inbox.phase !== "open"}
            onClick={() => {
              if (!ready || inbox.phase !== "open") return;
              peer.restart();
              write("Both feeds stopped. Each retries on its own.");
            }}
          >
            Restart server
          </button>
          <button
            aria-disabled={!ready}
            onClick={() => {
              if (!ready) return;
              peer.expire();
              write("The token expired. The app needs a new one.");
            }}
          >
            Expire token
          </button>
          <button onClick={toggle}>{paused ? "Resume tab" : "Pause tab"}</button>
          <button onClick={switchUser}>Switch user</button>
          <button
            onClick={() => {
              pin(!pinned);
              write(
                pinned
                  ? "Removed the extra NOVA price."
                  : "Another component shares the NOVA price.",
              );
            }}
          >
            {pinned ? "Remove component" : "Add component"}
          </button>
        </div>
      )}
      <div className="panels">
        <App key={desk.user} desk={desk} pinned={pinned} />
        <Radio desk={desk} prices={prices} inbox={inbox} resume={resume} />
      </div>
      <Log desk={desk} />
    </>
  );
}

const Gaps = lazy(() =>
  import("./gaps.js").catch(() => ({
    default: () => (
      <p className="log" role="status">
        Could not load the gap example. Reload the page to try again.
      </p>
    ),
  })),
);

const choices = ["Connections", "Resume", "Push", "Refetch", "Gaps"] as const;
type Example = (typeof choices)[number];

/** Keep the desk open between the two examples that use it.
 * @example
 * const demo = <Demo initial={session("Ada")} />;
 */
export function Demo({ initial }: { initial: Desk }) {
  const [example, choose] = useState<Example>("Connections");
  const [desk, change] = useState<Desk | null>(initial);

  function show(next: Example) {
    if (next === "Connections" || next === "Resume") {
      if (!desk) change(session("Ada"));
    } else if (desk) {
      desk.live.end();
      change(null);
    }
    choose(next);
  }
  function switchUser() {
    if (!desk) return;
    desk.peer.late();
    desk.live.end();
    const next = session(desk.user === "Ada" ? "Bo" : "Ada");
    next.write(`Cleared the old session. Signed in as ${next.user}.`);
    change(next);
  }
  return (
    <>
      <div className="choices" role="radiogroup" aria-label="Live examples">
        {choices.map((name) => (
          <label key={name}>
            <input
              type="radio"
              name="example"
              checked={name === example}
              onChange={() => show(name)}
            />
            <span>{name}</span>
          </label>
        ))}
      </div>
      {desk && <Market desk={desk} resume={example === "Resume"} switchUser={switchUser} />}
      {example === "Push" && <Push />}
      {example === "Refetch" && <Refetch />}
      {example === "Gaps" && (
        <Suspense
          fallback={
            <p className="log" role="status">
              Loading the gap example.
            </p>
          }
        >
          <Gaps />
        </Suspense>
      )}
    </>
  );
}
