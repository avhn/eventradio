import type { Frame, Wire } from "eventradio/websocket";

/** Give a historical WebSocket client an offline peer.
 * @example
 * const peer = new Peer();
 * peer.open();
 */
export class Peer implements Wire {
  readyState = 0;
  readonly sent: Frame[] = [];
  private readonly listeners = new Map<
    string,
    (input: { data?: unknown; code?: number }) => void
  >();

  addEventListener(name: string, listener: (input: { data?: unknown; code?: number }) => void) {
    this.listeners.set(name, listener);
  }
  removeEventListener(name: string) {
    this.listeners.delete(name);
  }
  open() {
    this.readyState = 1;
    this.listeners.get("open")?.({});
  }
  message(data: unknown) {
    this.listeners.get("message")?.({ data });
  }
  send(frame: Frame) {
    this.sent.push(frame);
  }
  close() {
    this.readyState = 3;
  }
}
