import { noop, type Controls } from "./list.js";
import type { Lifecycle, Stop } from "./types.js";

/** Keep connections open in a hidden tab by default. On return, check the connection
 * deadlines immediately. Set pauseAfterMs to disconnect after a delay, or zero to
 * pause as soon as the page is hidden. A freeze or pagehide always pauses the client.
 * Set silenceMs or a heartbeat on a source to detect a dead connection after sleep.
 * Going offline does not close a link. Going online lets waiting sources retry sooner.
 * On a server there is nothing to attach. A discarded page starts a new session.
 * @example
 * const desk = createClient({}, { lifecycle: page });
 * desk.end();
 * @example
 * const feed = createClient({}, { lifecycle: page({ pauseAfterMs: 30000 }) });
 * feed.end();
 */
export function page(options?: {
  /** Pause after this many milliseconds in the background. */
  readonly pauseAfterMs?: number;
}): Lifecycle;
export function page(controls: Parameters<Lifecycle>[0]): Stop;
export function page(options: Controls | { readonly pauseAfterMs?: number } = {}) {
  if ("wake" in options) return attach(options);
  const { pauseAfterMs } = options;
  validate(pauseAfterMs, "Page");
  return (controls: Controls) => attach(controls, pauseAfterMs);
}

function validate(delay: number | undefined, host: string) {
  if (delay !== undefined && (!Number.isSafeInteger(delay) || delay < 0))
    throw new RangeError(`${host} lifecycle: Use a nonnegative integer for pauseAfterMs.`);
}

function background(controls: Controls, delay?: number) {
  const { clock, pause, resume, wake } = controls;
  let hidden = false,
    paused = false;
  let cancel: Stop | undefined,
    due = Infinity;

  function clear() {
    cancel?.();
    cancel = undefined;
    due = Infinity;
  }
  function block() {
    clear();
    if (paused) return;
    paused = true;
    pause();
  }
  function check() {
    const left = due - clock.now();
    if (left <= 0) return block();
    const stop = clock.after(left, () => {
      if (stop === cancel) check();
    });
    cancel = stop;
  }
  function hide(immediate: boolean) {
    hidden = true;
    if (immediate) return block();
    if (!paused && !cancel && delay !== undefined) {
      due = clock.now() + delay;
      check();
    }
  }
  function show(returning: boolean, network = false) {
    hidden = false;
    if (clock.now() >= due) {
      block();
      // A pause callback can send us back into the background.
      if (hidden) return;
    }
    clear();
    if (paused) {
      paused = false;
      resume();
    } else if (returning) (network ? wake : (controls.foreground ?? wake))();
  }
  if (delay)
    controls.guard = (now) => {
      if (now >= due) block();
    };
  return { hide, show, clear, online: () => !hidden && wake() };
}

function attach(controls: Controls, delay?: number): Stop {
  const { window, document } = globalThis;
  if (!window || !document) return noop;
  const { hide, show, clear } = background(controls, delay);
  let frozen = false,
    away = false,
    hidden = false,
    online: boolean | undefined;
  function change(event?: Event) {
    const network = event?.type === "online" && online === false;
    switch (event?.type) {
      case "offline":
        online = false;
        return;
      case "online":
        if (online) return;
        online = true;
        break;
      case "freeze":
        frozen = true;
        break;
      case "resume":
        frozen = false;
        break;
      case "pagehide":
        away = true;
        break;
      case "pageshow":
        if (!away && !hidden && !(event as PageTransitionEvent).persisted) return;
        away = false;
    }
    // A cached page can thaw before it is shown, or be shown in a hidden tab.
    hidden = document.visibilityState === "hidden";
    if (hidden || frozen || away) hide(frozen || away);
    else show(!!event, network);
  }
  const doc = ["visibilitychange", "freeze", "resume"];
  const win = ["pagehide", "pageshow", "online", "offline"];
  for (const name of doc) document.addEventListener(name, change);
  for (const name of win) window.addEventListener(name, change);
  change();
  return () => {
    clear();
    for (const name of doc) document.removeEventListener(name, change);
    for (const name of win) window.removeEventListener(name, change);
  };
}

/** Pass the app state object itself so its methods keep their receiver.
 * @example
 * const lifecycle = (state: NativeState) => native(state);
 */
export interface NativeState {
  /** The initial state can be missing while the native side starts. */
  readonly currentState: string | null | undefined;
  /** Subscribe to state changes and return a removable subscription. */
  readonly addEventListener: (
    name: "change",
    receive: (state: string) => void,
  ) => {
    /** Remove only this listener. */
    readonly remove: Stop;
  };
}

/** Follow React Native AppState. Wait for the first active state. A brief inactive
 * state keeps the connection. Going into the background pauses it immediately by
 * default. Set pauseAfterMs to disconnect after a delay. On return, check the
 * deadline even if the system suspended the timer.
 * @example
 * declare const AppState: NativeState;
 * const phone = createClient({}, { lifecycle: native(AppState) });
 * phone.end();
 * @example
 * declare const AppState: NativeState;
 * // Pass the default export of @react-native-community/netinfo.
 * declare const NetInfo: {
 *   addEventListener(read: (state: { isConnected: boolean | null }) => void): Stop;
 * };
 * const lifecycle = native(AppState, {
 *   pauseAfterMs: 15000,
 *   onOnline(wake) {
 *     let offline = false;
 *     return NetInfo.addEventListener(({ isConnected }) => {
 *       if (isConnected === null) return;
 *       if (offline && isConnected) wake();
 *       offline = !isConnected;
 *     });
 *   },
 * });
 */
export function native(
  state: NativeState,
  options: {
    /** Call wake when the network returns. Return a function that stops listening. */
    readonly onOnline?: (wake: Stop) => Stop;
    /** Pause after this many milliseconds in the background. */
    readonly pauseAfterMs?: number;
  } = {},
): Lifecycle {
  const { pauseAfterMs = 0, onOnline } = options;
  validate(pauseAfterMs, "Native");
  return (controls) => {
    const { hide, show, clear, online } = background(controls, pauseAfterMs);
    let started = false,
      stopped = false;
    function change(value: NativeState["currentState"]) {
      if (stopped) return;
      if (value === "active") {
        const returning = started;
        started = true;
        show(returning);
      } else if (!started || value !== "inactive") hide(!started || value !== "background");
    }
    const subscription = state.addEventListener("change", change);
    function remove() {
      stopped = true;
      clear();
      subscription.remove();
    }
    try {
      change(state.currentState);
      const stop = onOnline?.(online);
      return () => {
        try {
          remove();
        } finally {
          stop?.();
        }
      };
    } catch (error) {
      remove();
      throw error;
    }
  };
}
