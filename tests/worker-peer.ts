/** Record requests and let the test decide when the worker answers.
 * @example
 * const peer = new WorkerPeer();
 * peer.reply(["ready", false]);
 */
export class WorkerPeer extends EventTarget {
  readonly sent: unknown[] = [];
  stops = 0;
  readonly open = () => this as unknown as Worker;
  postMessage(value: unknown) {
    this.sent.push(value);
  }
  terminate() {
    this.stops++;
  }
  reply(data: unknown) {
    this.dispatchEvent(new MessageEvent("message", { data }));
  }
}
