import type { Stop } from "eventradio";
import type { StreamFetch } from "eventradio/sse";
import type { Frame, Wire } from "eventradio/websocket";

// Only the far end is simulated. The socket receives JSON and the stream receives UTF-8 bytes.
const starts = { NOVA: 124.58, LIME: 38.21, REEF: 82.03 };
const symbols = Object.keys(starts);
const change = () => (Math.floor(Math.random() * 17) - 8) / 100;
type Listener = (event: { code?: number; data?: string }) => void;

class Socket implements Wire {
  readyState = 0;
  private readonly listeners = new Map<string, Listener>();
  private timer: ReturnType<typeof setInterval> | undefined;

  constructor(private readonly accepts: (login: Frame) => boolean) {
    queueMicrotask(() => {
      if (this.readyState !== 0) return;
      this.readyState = 1;
      this.listeners.get("open")?.({});
    });
  }

  addEventListener(name: string, listener: Listener) {
    this.listeners.set(name, listener);
  }
  removeEventListener(name: string, listener: Listener) {
    if (this.listeners.get(name) === listener) this.listeners.delete(name);
  }
  send(login: Frame) {
    queueMicrotask(() => {
      if (this.readyState !== 1) return;
      if (!this.accepts(login)) return this.drop(4401);
      const receive = this.listeners.get("message")!;
      receive({ data: JSON.stringify({ type: "ready" }) });
      const prices: Record<string, number> = { ...starts };
      let turn = 0;
      function tick() {
        const key = symbols[turn++ % symbols.length]!;
        const data = (prices[key] = prices[key]! + change());
        receive({ data: JSON.stringify({ event: "quote", key, data }) });
      }
      // Send the recent trades together, then one new price at a time.
      for (let i = 0; i < symbols.length * 24; i++) tick();
      this.timer = setInterval(tick, 650);
    });
  }
  // Hold onto a callback as if a price were already on its way when the user signs out.
  latePrice() {
    const receive = this.listeners.get("message");
    const data = JSON.stringify({ event: "quote", key: "NOVA", data: -1 });
    if (receive) setTimeout(() => receive({ data }), 700);
  }
  drop(code: number) {
    this.close();
    this.listeners.get("close")?.({ code });
  }
  close() {
    clearInterval(this.timer);
    this.readyState = 3;
  }
}

export function server(user: string, refreshed: Stop) {
  let socket: Socket | undefined;
  let disconnect: Stop | undefined;
  let revision = 1;
  const token = () => `${user}:${revision}`;
  const messages = [
    "saved a list",
    "added NOVA",
    "set a price alert",
    "followed REEF",
    "pinned LIME",
  ];
  let unread = user === "Ada" ? 2 : 4;

  const fetch: StreamFetch = (_url, { signal }) => {
    const encoder = new TextEncoder();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        function send(name: string, data: string | number) {
          controller.enqueue(encoder.encode(`event: ${name}\ndata: ${data}\n\n`));
        }
        function update() {
          const line = (index: number) => `${user} ${messages[index % messages.length]}`;
          send("messages", `${line(unread)}|${line(unread - 1)}`);
          send("unread", unread);
        }
        update();
        send("notice", "Reports are available");
        const timer = setInterval(() => {
          unread++;
          update();
          if (unread % 3 === 0)
            send("notice", unread % 2 ? "Markets are open" : "Reports are available");
        }, 4600);
        function close() {
          clearInterval(timer);
          signal.removeEventListener("abort", close);
          disconnect = undefined;
          controller.close();
        }
        disconnect = close;
        signal.addEventListener("abort", close, { once: true });
      },
    });
    return Promise.resolve(
      new Response(body, { headers: { "Content-Type": "text/event-stream" } }),
    );
  };

  let login = token();
  return {
    make: () => (socket = new Socket((frame) => frame === token())),
    fetch,
    token: async (refresh: boolean, signal: AbortSignal) => {
      if (refresh) {
        await new Promise((resolve) => setTimeout(resolve, 1500));
        signal.throwIfAborted();
        login = token();
        refreshed();
      }
      return login;
    },
    drop: () => socket?.drop(1006),
    restart() {
      socket?.drop(1012);
      disconnect?.();
    },
    expire() {
      revision++;
      socket?.drop(4401);
    },
    late: () => socket?.latePrice(),
  };
}
