import type { Client, Connection, Events, Options, Source, Store } from "./types.js";
import type { Run } from "./list.js";
import type { Definition } from "./rules.js";
import { bind, entries } from "./source.js";
import { defaults } from "./time.js";

/** Create a session. Reading events and watching status do not start any connections.
 * @example
 * const desk = createClient({});
 * desk.pause();
 * desk.resume();
 * desk.end();
 */
export function createClient<const M extends Readonly<Record<string, Source<Events>>>>(
  sources: M,
  options: Options = {},
): Client<M> {
  const controller = new AbortController();
  const scope = { signal: controller.signal, clock: options.clock ?? defaults };
  const run: Run = {
    ...scope,
    dead: false,
    paused: false,
    ticket: 0,
    depth: 0,
    jobs: new Set(),
    onError: options.onError,
    reporting: new Set(),
  };
  const events = Object.create(null) as Record<string, unknown>;
  const status = Object.create(null) as Record<string, Store<Connection>>;
  for (const [name, spec] of entries(sources)) {
    const link = bind(name, spec as Definition, run);
    events[name] = link.events;
    status[name] = link.status;
    run.jobs.add(link.update);
  }
  let suspending = false,
    wake = false;
  function update() {
    for (const job of run.jobs) job();
  }
  function resume() {
    if (run.dead) return;
    if (suspending) {
      wake = true;
      return;
    }
    wake = run.paused = false;
    update();
  }
  function pause() {
    if (run.dead || run.paused) return;
    suspending = run.paused = true;
    update();
    suspending = false;
    if (wake) resume();
  }
  function end() {
    if (run.dead) return;
    run.dead = true;
    run.onError = undefined;
    controller.abort();
    update();
    run.jobs.clear();
  }
  return { ...scope, events, status, pause, resume, end } as Client<M>;
}
