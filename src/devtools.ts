import { historyView } from "./panel-view.js";
import { defaults } from "./time.js";
import type { Recorder } from "./trace.js";
import type { Clock, Stop } from "./types.js";

/** Control how the display keeps time without changing how the client runs.
 * @example
 * const options: PanelOptions = { clock: fakeClock() };
 */
export interface PanelOptions {
  /** Supply a separate clock for the display. By default the panel uses real time. */
  readonly clock?: Clock;
}

/** Show retained decisions, not live status. Stop the display before changing sessions.
 * Copy and save include the entire displayed report, even when filters hide some rows.
 * @example
 * const recorder = createRecorder();
 * const close = mountPanel(document.body, recorder);
 * window.addEventListener("pagehide", close, { once: true });
 */
export function mountPanel(
  host: HTMLElement,
  recorder: Pick<Recorder, "read">,
  options: PanelOptions = {},
): Stop {
  const panel = display(recorder, options);
  panel.render(host, {});
  return panel.stop;
}

/** Register a read-only panel with the core from `@tanstack/devtools`, not a framework wrapper.
 * Pass the same recorder to the plugin and its trace hook to the client.
 * See [host setup](debugging.md#open-the-panel) to mount the core.
 * @example
 * const recorder = createRecorder();
 * const config = { plugins: [panelPlugin(recorder)] };
 */
export function panelPlugin(
  recorder: Pick<Recorder, "read">,
  options: PanelOptions = {},
): {
  /** The core uses this stable name to remember the tab. */
  readonly id: "eventradio";
  /** This is the title of the tab. */
  readonly name: "eventradio";
  /** Mount the display or update its theme and visibility. */
  readonly render: (host: HTMLDivElement, props: unknown) => void;
  /** Stop the display when the core removes the tab. */
  readonly destroy: (id: string) => void;
} {
  const panel = display(recorder, options);
  return { id: "eventradio", name: "eventradio", render: panel.render, destroy: panel.stop };
}

function display(recorder: Pick<Recorder, "read">, { clock = defaults }: PanelOptions) {
  let view: ReturnType<typeof historyView> | undefined;
  let cancel: Stop | undefined;
  let generation = 0;
  let visible = false;
  let next = -Infinity;

  function cancelPoll() {
    const turn = ++generation;
    const release = cancel;
    cancel = undefined;
    release?.();
    return turn;
  }

  function poll() {
    const turn = cancelPoll();
    if (turn !== generation || !view || !visible) return;
    const owner = view;
    const { node } = owner;
    const doc = node.ownerDocument;
    if (doc.hidden || doc.visibilityState === "hidden") return;
    try {
      const now = clock.now();
      if (turn !== generation) return;
      if (now >= next || next - now > 250) {
        next = now + 250;
        // A tab can be hidden with CSS without another call to render.
        const shown =
          node.checkVisibility?.({ visibilityProperty: true, opacityProperty: true }) ??
          node.getClientRects().length > 0;
        if (shown) {
          // A reader can stop the display, hide it or move it to another host.
          const fresh = recorder.read();
          if (turn === generation) owner.paint(fresh);
        }
      }
      if (turn !== generation) return;
      const release = clock.after(next - now, poll);
      if (turn === generation) cancel = release;
      else release();
    } catch (error) {
      if (owner === view) stop();
      throw error;
    }
  }

  function stop() {
    view?.node.ownerDocument.removeEventListener("visibilitychange", poll);
    view?.node.remove();
    view = undefined;
    visible = false;
    cancelPoll();
  }

  function render(host: HTMLElement, props: unknown) {
    if (view?.node.parentNode !== host) {
      // Cancelling the old timer can destroy the plugin or mount a replacement.
      const turn = generation + 1;
      stop();
      if (turn !== generation) return;
      view = historyView(host);
      host.ownerDocument.addEventListener("visibilitychange", poll);
    }
    const state = props && typeof props === "object" ? props : {};
    const theme = "theme" in state && state.theme;
    view.node.dataset.theme = theme === "dark" || theme === "light" ? theme : "auto";
    const active =
      !("visible" in state && state.visible === false) &&
      !("devtoolsOpen" in state && state.devtoolsOpen === false);
    if (visible === active) return;
    visible = active;
    poll();
  }
  return { render, stop };
}
