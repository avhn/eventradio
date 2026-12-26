import { createClient, type Problem, type Stop } from "eventradio";
import { ordered, type Snapshot } from "eventradio/ordered";
import { push } from "eventradio/push";
import { sse } from "eventradio/sse";
import { fromStore } from "eventradio/store";
import type { FakeClock } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";
import { channels, webSocket } from "eventradio/websocket";
import { request } from "../stream.js";
import { network } from "../wire.js";
import type { ledger } from "./ledger.js";

function change(raw: unknown) {
  if (
    raw &&
    typeof raw === "object" &&
    "seq" in raw &&
    typeof raw.seq === "number" &&
    "amount" in raw &&
    typeof raw.amount === "number" &&
    "id" in raw &&
    typeof raw.id === "string"
  ) {
    return { seq: raw.seq, amount: raw.amount, id: raw.id };
  }
  throw new Error("account.change: Send the sequence, amount and operation ID.");
}

function readBalance(raw: unknown) {
  if (
    raw &&
    typeof raw === "object" &&
    "seq" in raw &&
    typeof raw.seq === "number" &&
    "balance" in raw &&
    typeof raw.balance === "number"
  ) {
    return { at: { epoch: 3, seq: raw.seq }, state: raw.balance };
  }
  throw new Error("account.change: Send the balance and its sequence together.");
}

/** Sign in on five independent feeds. Only the push listener owns alerts.
 * @example
 * import { fakeClock } from "eventradio/testing";
 * import { ledger } from "./ledger.js";
 * const app = await login(ledger(100), "first", fakeClock(), true);
 * app.client.end();
 */
export async function login(
  bank: ReturnType<typeof ledger>,
  audience: string,
  clock: FakeClock,
  traced: boolean,
  seed?: Snapshot<number>,
  alerts: string[] = [],
) {
  const trades = network();
  const account = network();
  const streams: ReturnType<typeof request>[] = [];
  const pushes: ((data: unknown) => void)[] = [];
  const readers = new Set<Stop>();
  let depth = 10;
  const book = {
    getSnapshot: () => depth,
    on(_name: "change", read: Stop) {
      readers.add(read);
      return () => readers.delete(read);
    },
  };
  const errors: Problem[] = [];
  const recorder = createRecorder({ clock, limits: { ageMs: 3_600_000 } });
  const balance = ordered({
    mode: "dense",
    decode: change,
    position: (entry) => ({ epoch: 3, seq: entry.seq }),
    seed: () => seed,
    snapshot: bank.snapshot,
    readSnapshot: readBalance,
    replay: bank.replay,
    apply: (total, entry) => total + entry.amount,
  });
  const client = createClient(
    {
      book: fromStore(book, { events: ["change"], current: () => true }),
      market: webSocket("wss://example.org/trades", { trade: Number }, { make: trades.make }),
      account: webSocket(
        "wss://example.org/account",
        { change: balance },
        {
          make: account.make,
          protocol: channels,
          retryMinMs: 10,
          retryMaxMs: 10,
        },
      ),
      notices: sse(
        "https://example.org/notices",
        { note: String },
        {
          fetch(url, init) {
            const stream = request(url, init);
            streams.push(stream);
            return stream.response.promise;
          },
        },
      ),
      hints: push(
        (receive) => {
          pushes.push(receive);
          return () => {
            pushes.splice(pushes.indexOf(receive), 1);
          };
        },
        { audience },
      ),
    },
    { clock, onError: (error) => errors.push(error), ...(traced && { trace: recorder.trace }) },
  );

  const feed = client.events;
  const wallet = feed.account.change;
  const log = {
    history: new Array<number>(),
    audit: new Array<string>(),
    balances: new Array<Snapshot<number> | undefined>(),
    current: new Array<Snapshot<number> | undefined>(),
    depth: new Array<number>(),
    trades: new Array<number>(),
    notices: new Array<string>(),
    hints: new Array<string>(),
    alerts,
  };
  wallet.status.subscribe(() => {
    if (wallet.status.getSnapshot().freshness === "current")
      log.current.push(wallet.value.getSnapshot());
  });
  wallet.on(({ seq }) => {
    log.history.push(seq);
    log.balances.push(wallet.value.getSnapshot());
  });
  wallet.on(({ id }) => log.audit.push(id));
  feed.book.update.on((n) => log.depth.push(n));
  feed.market.trade.on((n) => log.trades.push(n));
  feed.notices.note.on((text) => log.notices.push(text));
  feed.hints.hint.on(({ id }) => {
    log.hints.push(id);
    if (!alerts.includes(id)) alerts.push(id);
  });
  trades.sockets[0]!.open();
  await streams[0]!.reply();

  return {
    client,
    account,
    wallet,
    errors,
    log,
    recorder,
    trades,
    streams,
    pushes,
    readers,
    hint: (id: string, to = audience) => pushes[0]!({ audience: to, id }),
    async tick() {
      depth++;
      for (const read of readers) read();
      trades.sockets[0]!.message(JSON.stringify({ event: "trade", data: depth * 2 }));
      await streams[0]!.push(`event: note\ndata: N${depth}\n\n`);
    },
  };
}
