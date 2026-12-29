import { createClient, latest, type Stop } from "eventradio";
import { socketIO, type Socket, type SocketFrame } from "eventradio/socket-io";
import { fakeClock } from "eventradio/testing";
import { same } from "./check.js";

// The transport is already connected. The server still has to announce readiness.
class Peer implements Socket {
  connected = true;
  active = true;
  io = { reconnection() {}, on() {}, off() {} };
  on() {}
  off() {}
  connect() {}
  disconnect() {
    this.connected = false;
  }
  receive!: (...frame: SocketFrame) => void;
  onAny(listener: (...frame: SocketFrame) => void) {
    this.receive = listener;
  }
  offAny() {}
  timeout() {
    return this;
  }
  readonly pending = new Map<string, unknown>();
  emit(name: string, ...args: unknown[]) {
    this.pending.set(name, args.at(-1));
  }
  answer(name: string, value: string) {
    const reply = this.pending.get(name);
    if (typeof reply !== "function") throw new Error(`Missing ${name} callback.`);
    this.pending.delete(name);
    Reflect.apply(reply, undefined, [null, value]);
  }
}

const clock = fakeClock([0.9]);
let peer!: Peer;
let wake!: Stop;
const board = socketIO(
  () => (peer = new Peer()),
  { count: latest(Number) },
  {
    retryOnReturn: true,
    retryMinMs: 100,
    connectTimeoutMs: 200,
    answerTimeoutMs: 10,
    protocol: {
      waitForReady: true,
      read: ([event, data]) => (event === "ready" ? { type: "ready" } : { event, data }),
      heartbeat: { everyMs: 100, immediate: true, confirms: true, frame: () => ["ping"] },
    },
    acks: {
      heartbeat: { accept: ([answer]) => answer === "ok" },
      room: ({ event }) => ({
        join: ["join", event],
        leave: ["leave", event],
        classifyJoin: ([answer]) =>
          answer === "yes" ? "joined" : answer === "no" ? "denied" : "retryable",
        acceptLeave: ([answer]) => answer === "ok",
      }),
    },
  },
);
const errors: string[] = [];
const live = createClient(
  { board },
  {
    clock,
    onError: ({ code }) => errors.push(code),
    lifecycle(controls) {
      wake = controls.wake;
      return () => {};
    },
  },
);
const { count } = live.events.board;
const seen: number[] = [];
count.on((n) => seen.push(n));
try {
  same(peer.pending.size, 0);
  peer.receive("ready");
  peer.answer("ping", "ok");
  peer.receive("count", 7);
  same(seen.length, 0);
  same(count.value.getSnapshot(), undefined);
  peer.answer("join", "yes");
  same(seen.join(), "7");

  // A bad heartbeat loses the link. The first opening after the return times out.
  clock.advance(100);
  peer.answer("ping", "bad");
  clock.advance(10);
  same(live.status.board.getSnapshot().phase, "waiting");
  wake();
  clock.advance(200);
  same(errors.join(), "timeout,timeout");
  // The next try fits in the first retry window instead of the doubled one.
  clock.advance(100);
  same(live.status.board.getSnapshot().phase, "connecting");
  peer.receive("ready");
  same(count.value.getSnapshot(), 7);
  peer.answer("join", "no");
  same(count.status.getSnapshot().joinFailure, "denied");
  same(count.value.getSnapshot(), undefined);
} finally {
  live.end();
}
same(clock.pending(), 0);
