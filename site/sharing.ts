import { createClient, latest, source, type Adapter, type Sink, type Stop } from "eventradio";
import { tabs } from "eventradio/tabs";

interface Viewer {
  /** This name is shared only by the two viewers of this demo. */
  readonly name: string;
  /** Each real adapter start opens a connection to this simulated server. */
  readonly adapter: Adapter;
  /** Show this viewer's channel readiness and most recent value. */
  readonly show: (text: string, ready: boolean) => void;
}

type Peer = HTMLIFrameElement & { viewer: Viewer; end?: Stop };

function watch({ name, adapter, show }: Viewer) {
  const feed = source(adapter, { count: latest(Number) });
  const live = createClient({ counter: tabs(feed, { name }) });
  const count = live.events.counter.count;
  function render() {
    const ready = count.status.getSnapshot().phase === "active";
    const value = count.value.getSnapshot();
    show(ready ? String(value ?? "Ready") : "Waiting", ready);
  }
  const unwatch = count.status.subscribe(render);
  count.on(render);
  return () => {
    unwatch();
    live.end();
  };
}

/** Start the iframe's own client in its own browser realm.
 * @example
 * if (window.frameElement?.id === "sharing-peer") joinFrame();
 */
export function joinFrame() {
  const frame = window.frameElement as Peer | null;
  if (frame?.viewer) frame.end = watch(frame.viewer);
}

function counter(changed: (connections: number) => void) {
  let value = 0;
  const connections = new Set<Set<Sink>>();
  const adapter: Adapter = {
    owner: "owned",
    create: () => (attempt) => {
      const listeners = new Set<Sink>();
      return {
        start() {
          connections.add(listeners);
          changed(connections.size);
          attempt.ready((sink) => {
            listeners.add(sink);
            sink.joined();
            return () => listeners.delete(sink);
          });
        },
        stop() {
          if (connections.delete(listeners)) changed(connections.size);
        },
      };
    },
  };
  return {
    adapter,
    send() {
      value++;
      for (const listeners of connections) for (const sink of listeners) sink.receive(value);
    },
  };
}

/** Bind the controls and run the demo only while its disclosure is open.
 * @example
 * const section = document.querySelector<HTMLDetailsElement>("#sharing");
 * if (section) mountSharing(section, import.meta.url);
 */
export function mountSharing(section: HTMLDetailsElement, entry: string) {
  const field = (key: string) => section.querySelector<HTMLElement>(`[data-sharing="${key}"]`)!;
  const first = field("first");
  const second = field("second");
  const count = field("connections");
  const peer = field("peer") as HTMLButtonElement;
  const send = field("send") as HTMLButtonElement;
  let demo: ReturnType<typeof counter> | undefined;
  let end: Stop | undefined;
  let frame: Peer | undefined;
  let name: string;
  let firstReady = false;
  let secondReady = false;

  function controls() {
    send.disabled = !firstReady || (frame !== undefined && !secondReady);
  }

  function removePeer() {
    frame?.end?.();
    frame?.remove();
    frame = undefined;
    secondReady = false;
    controls();
    second.textContent = "Not open";
    peer.textContent = "Add second viewer";
  }
  peer.onclick = () => {
    if (!demo || !section.open) return;
    if (frame) return removePeer();
    const script = document.createElement("script");
    script.type = "module";
    script.src = entry;
    frame = document.createElement("iframe") as Peer;
    frame.id = "sharing-peer";
    frame.hidden = true;
    frame.title = "Second viewer";
    frame.viewer = {
      name,
      adapter: demo.adapter,
      show(text, ready) {
        second.textContent = text;
        secondReady = ready;
        controls();
      },
    };
    frame.srcdoc = script.outerHTML;
    second.textContent = "Waiting";
    peer.textContent = "Remove second viewer";
    section.append(frame);
    controls();
  };
  send.onclick = () => demo?.send();

  function toggle() {
    if (section.open) {
      if (demo) return;
      name = `counter:demo-${crypto.getRandomValues(new Uint32Array(4)).join("-")}`;
      demo = counter((connections) => {
        count.textContent = String(connections);
      });
      peer.disabled = false;
      end = watch({
        name,
        adapter: demo.adapter,
        show(text, ready) {
          first.textContent = text;
          firstReady = ready;
          controls();
        },
      });
    } else {
      removePeer();
      end?.();
      end = undefined;
      demo = undefined;
      peer.disabled = true;
      first.textContent = "Waiting";
      firstReady = false;
      controls();
    }
  }
  section.addEventListener("toggle", toggle);
  toggle();
}
