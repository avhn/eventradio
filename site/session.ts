import { createClient, latest, type Channel, type Stop } from "eventradio";
import { page } from "eventradio/resume";
import { sse } from "eventradio/sse";
import { prices as priceFeed } from "./connect.js";
import { server } from "./server.js";

function store<T>(value: T) {
  const watchers = new Set<Stop>();
  return {
    getSnapshot: () => value,
    subscribe(notify: Stop) {
      watchers.add(notify);
      return () => watchers.delete(notify);
    },
    set(next: T) {
      value = next;
      for (const notify of watchers) notify();
    },
  };
}

// Count the app's actual registrations. Watching status does not acquire a channel.
function counter() {
  const total = store(0);
  function count(stop: Stop) {
    total.set(total.getSnapshot() + 1);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      stop();
      total.set(total.getSnapshot() - 1);
    };
  }
  function track<T>(channel: Channel<T>): Channel<T> {
    return {
      ...channel,
      on: (handler, options) => count(channel.on(handler, options)),
      value: {
        getSnapshot: channel.value.getSnapshot,
        subscribe: (notify) => count(channel.value.subscribe(notify)),
      },
    };
  }
  return { total, track };
}

/** Open a desk for one login. End it before opening the next one.
 * @example
 * const desk = session("Ada");
 * desk.live.end();
 */
export function session(user: string) {
  const log = store<string[]>([]);
  const write = (message: string) => log.set([message, ...log.getSnapshot().slice(0, 1)]);
  const prices = counter();
  const inbox = counter();
  const peer = server(user, () => write("The app fetched a new token."));
  const retry = { retryMinMs: 4000, retryMaxMs: 4000, stableMs: 1000 };
  const live = createClient(
    {
      prices: priceFeed(peer.token, { ...retry, make: peer.make }),
      inbox: sse(
        "https://desk.example/inbox",
        { messages: latest(String), unread: latest(Number), notice: latest(String) },
        { ...retry, fetch: peer.fetch },
      ),
    },
    {
      lifecycle: page({ pauseAfterMs: 0 }),
      onError(problem) {
        // Disconnects are expected. The controls and the two connection states explain them.
        if (problem.code !== "transport") console.error(problem.message, problem.cause);
      },
    },
  );
  // A tab switch and the controls below the example chooser can both pause the desk.
  let paused = false;
  live.status.prices.subscribe(() => {
    const next = live.status.prices.getSnapshot().phase === "paused";
    if (paused === next) return;
    paused = next;
    write(
      paused ? "Paused the desk. Both feeds stopped." : "Resumed the desk with the same listeners.",
    );
  });
  const quotes = ["NOVA", "LIME", "REEF"].map((name) => ({
    name,
    quote: prices.track(live.events.prices.quote(name)),
  }));
  const { messages, unread, notice } = live.events.inbox;
  const channels = [...quotes.map(({ quote }) => quote), messages, unread, notice];
  let current = false;
  for (const { status } of channels) {
    status.subscribe(() => {
      const fresh = channels.every(
        (channel) => channel.status.getSnapshot().freshness === "current",
      );
      if (fresh && !current) write("All prices, messages and notices are current.");
      current = fresh;
    });
  }
  write(`Started a session for ${user}.`);
  return {
    user,
    live,
    peer,
    quotes,
    log,
    write,
    messages: inbox.track(messages),
    unread: inbox.track(unread),
    notice: inbox.track(notice),
    priceCount: prices.total,
    inboxCount: inbox.total,
  };
}

/** The feeds and controls for one signed-in user belong together.
 * @example
 * const desk: Desk = session("Ada");
 * desk.live.end();
 */
export type Desk = ReturnType<typeof session>;
