import type { Client, Connection, Options, Source, Store } from "./types.js";
import type { Controls, Run } from "./list.js";
import type { Definition, InputEvents } from "./rules.js";
import { bind, entries } from "./source.js";
import { defaults } from "./time.js";

/** Create a session. Reading events and watching status do not start any connections.
 * @example
 * const desk = createClient({});
 * desk.pause();
 * desk.resume();
 * desk.end();
 */
export function createClient<const M extends Readonly<Record<string, Source<InputEvents>>>>(
  sources: M,
  options: Options = {},
): Client<M> {
  const controller = new AbortController();
  const scope = { signal: controller.signal, clock: options.clock ?? defaults };
  const jobs: Run["jobs"] = new Set();
  const run: Run = {
    ...scope,
    dead: false,
    paused: false,
    now: 0,
    swept: false,
    ticket: 0,
    depth: 0,
    jobs,
    onError: options.onError,
  };
  if (options.trace)
    run.trace = { write: options.trace, ids: new Map(), next: 0, remaining: 524288 };
  const events = Object.create(null) as Record<string, unknown>;
  const status = Object.create(null) as Record<string, Store<Connection>>;
  for (const [name, spec] of entries(sources)) {
    const link = bind(name, spec as Definition, run);
    events[name] = link.events;
    status[name] = link.status;
  }
  let manual = false,
    hidden = false,
    suspending = false;
  function update(wake?: boolean, network?: boolean) {
    for (const job of jobs) job(wake, network);
  }
  function reconcile(wake?: boolean, network?: boolean) {
    if (run.dead || suspending) return;
    const blocked = manual || hidden;
    if (blocked && run.paused && !wake) return;
    suspending = run.paused = blocked;
    run.returning = wake;
    update(wake, network);
    run.returning = false;
    suspending = false;
    // An abort handler can lift a block. Finish detaching every source first.
    if (blocked && !(manual || hidden)) reconcile();
  }
  const controls: Controls = {
    clock: scope.clock,
    pause() {
      hidden = true;
      reconcile();
    },
    resume() {
      if (!hidden) return;
      hidden = false;
      reconcile(true);
    },
    wake: () => reconcile(true, true),
  };
  // A lifecycle that spreads the controls can supply its own wake.
  Object.defineProperty(controls, "foreground", { value: () => reconcile(true) });
  let detach = options.lifecycle?.(controls);
  run.guard = controls.guard;
  function end() {
    if (run.dead) return;
    run.dead = true;
    run.onError = undefined;
    controller.abort();
    update();
    run.trace = undefined;
    jobs.clear();
    delete run.guard;
    try {
      detach?.();
    } catch {
      // The session is already closed. There is no live error handler.
    }
    detach = undefined;
  }
  return {
    ...scope,
    events,
    status,
    pause() {
      manual = true;
      reconcile();
    },
    resume() {
      manual = false;
      reconcile();
    },
    end,
  } as Client<M>;
}
