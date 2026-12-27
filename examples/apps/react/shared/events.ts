import { keyed } from "eventradio";
import { ordered, type Recovery, type Replay, type Snapshot } from "eventradio/ordered";

// The hub numbers every publication and sends it as { at, data }.
export interface Numbered<T> {
  readonly at: { readonly epoch: number; readonly seq: number };
  readonly data: T;
}

// Reads the server's history of one channel: its whole state, or the changes after a position.
export type History = (
  event: "rush" | "budget",
  request: Recovery,
  after?: Recovery["after"],
) => Promise<unknown>;

function record(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function position(value: unknown): value is Numbered<unknown>["at"] {
  return record(value) && Number.isSafeInteger(value.epoch) && Number.isSafeInteger(value.seq);
}

function numbered<T>(event: string, data: (value: unknown) => value is T) {
  return (raw: unknown): Numbered<T> => {
    if (record(raw) && position(raw.at) && data(raw.data)) return { at: raw.at, data: raw.data };
    throw new TypeError(`board.${event}: Check the message the server sends.`);
  };
}

const orderId = (value: unknown): value is { order: string } =>
  record(value) && typeof value.order === "string";
const rushSwitch = (value: unknown): value is { on: boolean } =>
  record(value) && typeof value.on === "boolean";
const amount = (value: unknown): value is { cents: number } =>
  record(value) && Number.isSafeInteger(value.cents);
const total = (value: unknown): value is number => Number.isSafeInteger(value);

function snapshotOf<S>(event: string, state: (value: unknown) => value is S) {
  const read = numbered(event, state);
  return (raw: unknown): Snapshot<S> => {
    if (!record(raw)) throw new TypeError(`board.${event}: Check the snapshot.`);
    const { at, data } = read({ at: raw.at, data: raw.state });
    return { at, state: data };
  };
}

// The events of one depot. The server imports only the type of this.
export function boardEvents(history: History) {
  const replay = (event: "rush" | "budget") => (request: Recovery) =>
    history(event, request, request.after) as Promise<Replay>;
  const changed = numbered("order.changed", orderId);
  const switched = numbered("rush", rushSwitch);
  const booked = numbered("budget", amount);
  const readSwitch = snapshotOf("rush", rushSwitch);
  const readTotal = snapshotOf("budget", total);
  // A switch is a tiny state: the latest change replaces it.
  const rush = ordered({
    mode: "dense",
    decode: switched,
    position: (change) => change.at,
    snapshot: (request) => history("rush", request),
    readSnapshot: readSwitch,
    apply: (_, change) => change.data,
    replay: replay("rush"),
  });
  // Every change counts, so a gap has to be filled before the sum is current again.
  const budget = ordered({
    mode: "dense",
    decode: booked,
    position: (change) => change.at,
    snapshot: (request) => history("budget", request),
    readSnapshot: readTotal,
    apply: (cents, change) => cents + change.data.cents,
    replay: replay("budget"),
  });
  return {
    // Only says that the list is out of date. The list itself comes over HTTP.
    "order.changed": keyed((raw: unknown) => changed(raw).data),
    rush: keyed(rush),
    budget: keyed(budget),
  };
}

export type BoardEvents = ReturnType<typeof boardEvents>;
