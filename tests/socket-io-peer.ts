import { Manager, Socket } from "socket.io-client";

// Keep the real listener lists. Replace only the network and the timing of its signals.
export class Peer extends Socket {
  running = false;
  starts = 0;
  closes = 0;
  readonly writes: unknown[][] = [];

  constructor() {
    super(new Manager({ autoConnect: false }), "/");
  }

  override get active() {
    return this.running;
  }

  override connect() {
    this.starts++;
    this.running = true;
    return this;
  }

  override disconnect() {
    this.closes++;
    this.down("io client disconnect");
    return this;
  }

  override emit(name: string, ...args: unknown[]) {
    this.writes.push([name, ...args]);
    return this;
  }

  up() {
    this.running = this.connected = true;
    this.emitReserved("connect");
  }

  down(reason: Socket.DisconnectReason = "transport close") {
    this.running = reason === "transport close";
    this.connected = false;
    this.emitReserved("disconnect", reason);
  }

  error(error: Error, active = false) {
    this.running = active;
    this.emitReserved("connect_error", error);
  }

  incoming(name: string, ...args: unknown[]) {
    for (const receive of this.listenersAny().slice()) receive(name, ...args);
  }

  listenersLeft() {
    return [
      ...this.listenersAny(),
      ...this.listeners("connect"),
      ...this.listeners("connect_error"),
      ...this.listeners("disconnect"),
      ...this.io.listeners("ping"),
    ];
  }
}
