// A typical wrapper written inside an app: log in, subscribe by topic, retry, ping.
type Handler = (body: unknown) => void;

export class Live {
  private socket: WebSocket | undefined;
  private readonly handlers = new Map<string, Handler>();
  private readonly queue: string[] = [];
  private ping: ReturnType<typeof setInterval> | undefined;
  private retry: ReturnType<typeof setTimeout> | undefined;
  private closed = false;
  private ready = false;

  constructor(
    private readonly url: string,
    private readonly token: string,
  ) {
    this.open();
  }

  subscribe(topic: string, handler: Handler) {
    this.handlers.set(topic, handler);
    if (this.ready) this.socket?.send(JSON.stringify({ op: "sub", topic }));
  }

  send(command: object) {
    const frame = JSON.stringify(command);
    if (this.ready) this.socket?.send(frame);
    else this.queue.push(frame);
  }

  close() {
    this.closed = true;
    clearTimeout(this.retry);
    clearInterval(this.ping);
    this.socket?.close();
  }

  private open() {
    const socket = new WebSocket(this.url);
    this.socket = socket;
    socket.addEventListener("open", () => {
      socket.send(JSON.stringify({ op: "auth", token: this.token }));
      this.ping = setInterval(() => socket.send(JSON.stringify({ op: "ping" })), 30_000);
    });
    socket.addEventListener("message", ({ data }) => {
      const frame = JSON.parse(String(data)) as { op: string; topic?: string; body?: unknown };
      if (frame.op === "ready") {
        this.ready = true;
        for (const topic of this.handlers.keys()) socket.send(JSON.stringify({ op: "sub", topic }));
        for (const waiting of this.queue.splice(0)) socket.send(waiting);
      }
      if (frame.op === "msg") this.handlers.get(frame.topic!)?.(frame.body);
    });
    socket.addEventListener("close", () => {
      this.ready = false;
      clearInterval(this.ping);
      if (!this.closed) this.retry = setTimeout(() => this.open(), 250);
    });
  }
}
