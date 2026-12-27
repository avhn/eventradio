import { keyed, latest, source, type Sink } from "eventradio";
import { serveWorker } from "eventradio/worker";
import type { Delivery } from "../src/channel.js";

const prices = {
  quote: keyed(
    latest((value) => {
      if (value === "bad") throw new TypeError("Check the price.");
      return Number(value) + 1;
    }),
  ),
  frame: (value: unknown) => value,
  detached: Number,
};

let nested: Sink | undefined;
serveWorker({
  borrowed: source(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          const open = () =>
            attempt.ready((sink) => {
              sink.joined();
              sink.receive(sink.id);
              return () => {};
            });
          open().down();
          open();
        },
        stop() {},
      }),
    },
    { tick: Number },
  ),
  checks: source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          const bytes = new Uint8Array([1, 2, 3]).buffer;
          let frame: Sink | undefined;
          const online = attempt.ready((sink) => {
            sink.joined();
            if (sink.event === "frame") frame = sink;
            else if (sink.event === "partial") {
              const input = sink as Delivery;
              input.problem("Empty.", null);
              input.problem("Incomplete.", 3);
              input.problem("Invalid.", "bad");
            } else {
              if (sink.event === "nested") nested = sink;
              sink.receive(1, 1);
            }
            return () => {};
          });
          if (frame) {
            frame.receive(bytes);
            online.beat();
            frame.receive(bytes);
          }
        },
        stop() {
          nested = undefined;
        },
      }),
    },
    {
      frame: (raw: unknown) => raw,
      nested: (raw: unknown) => {
        if (raw === 1) nested?.receive(2, 1);
        return Number(raw);
      },
      partial: (raw: unknown) => {
        if (typeof raw !== "number") throw new TypeError("Invalid result.");
        return raw + 1;
      },
      promise: () => Promise.resolve(1) as unknown as number,
      invalid: (): number => {
        throw new Error("Invalid input.", { cause: () => {} });
      },
      ok: Number,
    },
  ),
  market: (token) =>
    source(
      {
        owner: "owned",
        create: () => (attempt) => ({
          start() {
            void token().then((text) => {
              if (!attempt.live()) return;
              if (text === "rotate") return attempt.fail("refresh");
              const bytes = new Uint8Array([11, 12]);
              attempt.ready((sink) => {
                sink.joined();
                if (sink.event === "quote") {
                  if (sink.key === "exit") process.exit(0);
                  else sink.receive(sink.key === "reject" ? "bad" : text);
                } else if (sink.event === "frame") {
                  if (text === "partial") sink.receive(bytes.subarray(0, 1), 2);
                  else {
                    sink.receive(bytes.buffer);
                    sink.receive(bytes);
                  }
                } else queueMicrotask(() => sink.receive(bytes.byteLength));
                return () => {};
              });
            });
          },
          stop() {},
        }),
      },
      prices,
    ),
});
