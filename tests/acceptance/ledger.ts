import type { Position, Replay } from "eventradio/ordered";

interface Change {
  seq: number;
  id: string;
  amount: number;
}

interface Request {
  kind: "replay" | "snapshot";
  after: Position | undefined;
  signal: AbortSignal;
  reply: () => Promise<void>;
}

/** This account keeps the full ledger for the auditor even after its replay window closes.
 * @example
 * const account = ledger(100);
 * account.post("D7", 25);
 * account.balance(42);
 */
export function ledger(opening: number) {
  const entries: Change[] = [];
  const requests: Request[] = [];
  const head = () => 41 + entries.length;
  const balance = (seq = head()) =>
    entries.filter((e) => e.seq <= seq).reduce((total, e) => total + e.amount, opening);
  let floor = 41;

  // Take the cut now, but let the network return it even after cancellation.
  function hold<T>(
    kind: Request["kind"],
    signal: AbortSignal,
    after: Position | undefined,
    cut: T,
  ) {
    const { promise, resolve } = Promise.withResolvers<T>();
    requests.push({
      kind,
      signal,
      after,
      async reply() {
        resolve(cut);
        await promise;
      },
    });
    return promise;
  }

  return {
    requests,
    balance,
    post(id: string, amount: number) {
      const entry = { seq: head() + 1, id, amount };
      entries.push(entry);
      return entry;
    },
    expire() {
      floor = head();
    },
    snapshot: ({ signal }: { signal: AbortSignal }) =>
      hold("snapshot", signal, undefined, { seq: head(), balance: balance() }),
    replay: ({ signal, after }: { signal: AbortSignal; after: Position | undefined }) => {
      const seq = typeof after === "number" ? after : after?.seq;
      const at = { epoch: 3, seq: head() };
      return hold<Replay>(
        "replay",
        signal,
        after,
        seq === undefined || seq < floor
          ? "expired"
          : {
              head: at,
              end: at,
              items: entries.filter((e) => e.seq > seq),
            },
      );
    },
  };
}
