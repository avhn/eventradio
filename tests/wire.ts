import type { Frame, Wire } from "eventradio/websocket";

type Input = { data?: unknown; code?: number };
type Listener = (input: Input) => void;

class Socket implements Wire {
  readyState = 0;
  binaryType = "blob";
  bufferedAmount: number | undefined = 0;
  readonly sent: Frame[] = [];
  readonly listeners = new Map<string, Listener>();
  closes = 0;

  constructor(
    readonly url: string,
    readonly protocols?: string[],
  ) {}

  addEventListener(name: string, listener: Listener) {
    this.listeners.set(name, listener);
  }
  removeEventListener(name: string, listener: Listener) {
    if (this.listeners.get(name) === listener) this.listeners.delete(name);
  }
  open() {
    this.readyState = 1;
    this.listeners.get("open")?.({});
  }
  message(data: unknown) {
    this.listeners.get("message")?.({ data });
  }
  error() {
    this.listeners.get("error")?.({});
  }
  drop(code = 1006) {
    this.readyState = 3;
    this.listeners.get("close")?.({ code });
  }
  send(frame: Frame) {
    this.sent.push(frame);
  }
  close() {
    this.closes++;
    this.readyState = 3;
  }
}

/** Keep old sockets so a test can call a listener saved before a reconnect.
 * @example
 * const { make, sockets } = network();
 * make("wss://example.org");
 * sockets[0]!.open();
 */
export function network() {
  const sockets: Socket[] = [];
  return {
    sockets,
    make: (url: string, protocols?: string[]) => {
      const socket = new Socket(url, protocols);
      sockets.push(socket);
      return socket;
    },
  };
}
