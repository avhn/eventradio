import { createClient, keyed, latest } from "eventradio";
import { fromWorker, type WorkerOptions } from "eventradio/worker";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

const readToken: NonNullable<WorkerOptions["token"]> = async ({ signal, refresh }) => {
  const response = await fetch("/market-token", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ refresh }),
    signal,
  });
  if (!response.ok) throw new Error("market.quote: Check the credential endpoint.");
  return response.text();
};

/** Start a page session. Read the current credential only when the worker asks for it.
 * @example
 * const desk = watchPrices();
 * window.addEventListener("pagehide", () => desk.end(), { once: true });
 */
export function watchPrices(token = readToken) {
  const market = fromWorker(
    () => new Worker(new URL("./market-worker.js", import.meta.url), { type: "module" }),
    { quote: keyed(latest(price)) },
    { token, decode: "worker" },
  );
  const desk = createClient({ market });
  desk.events.market.quote("NOVA").on((price) => console.log(price));
  return desk;
}
