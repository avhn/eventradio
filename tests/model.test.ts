import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient, latest, type Stop } from "eventradio";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

const action = fc.constantFrom(
  "listen",
  "listen",
  "stop",
  "connect",
  "drop",
  "emit",
  "pause",
  "resume",
  "time",
  "time",
  "late",
  "end",
);

test("random connections, listeners and sleeps agree with a single-subscription model at every step", () => {
  fc.assert(
    fc.property(fc.array(action, { minLength: 20, maxLength: 100 }), (actions) => {
      const options = setup();
      const wire = testSource(
        { n: latest(Number) },
        { policy: { keepMs: 3, retryMinMs: 4, retryMaxMs: 4 } },
      );
      const client = createClient({ meter: wire.source }, options);
      const { n } = client.events.meter;
      const actual: number[] = [],
        expected: number[] = [];
      const stops: Stop[] = [];
      let now = 0,
        hold = Infinity,
        retry = 0,
        starts = 0,
        ready = 0,
        joined = false;
      let connecting = false,
        open = false,
        paused = false,
        ended = false,
        current = false;
      let value: number | undefined;
      function close() {
        hold = Infinity;
        open = connecting = joined = current = false;
        if (!stops.length) value = undefined;
      }
      function reconcile() {
        if (now >= hold) close();
        if (!paused && stops.length && !open && !connecting && now >= retry) {
          starts++;
          connecting = true;
        }
        if (open && stops.length) joined = true;
      }
      const script = ["listen", "connect", ...actions, "end", "late", "emit", "time"];
      for (const [i, op] of script.entries()) {
        const peer = wire.starts ? wire.at(wire.starts - 1) : undefined;
        switch (op) {
          case "listen": {
            const stop = n.on((v) => actual.push(v));
            if (!ended) {
              stops.push(stop);
              hold = Infinity;
            }
            break;
          }
          case "stop": {
            const stop = stops.pop();
            stop?.();
            stop?.();
            if (stop && !stops.length) {
              if (open || connecting) hold = now + 3;
              else close();
            }
            break;
          }
          case "connect":
            peer?.open();
            if (connecting) {
              connecting = false;
              open = true;
              ready++;
            }
            break;
          case "drop":
            peer?.fail("retry");
            if (open || connecting) {
              close();
              retry = now + 2;
            }
            break;
          case "pause":
            client.pause();
            paused = true;
            close();
            break;
          case "resume":
            client.resume();
            paused = false;
            break;
          case "time": {
            const ms = i % 5;
            options.clock.advance(ms);
            now += ms;
            break;
          }
          case "late":
            if (wire.starts > 1) {
              wire.at(0).joins[0]?.receive(-1);
              wire.at(0).fail("refused");
            }
            break;
          case "emit":
            wire.emit("n", i);
            if (joined) {
              current = stops.length > 0;
              if (current) value = i;
              for (let k = 0; k < stops.length; k++) expected.push(i);
            }
            break;
          case "end":
            client.end();
            stops.length = 0;
            ended = true;
            close();
            break;
        }
        reconcile();
        const link = client.status.meter.getSnapshot();
        expect(link.phase).toBe(
          ended
            ? "ended"
            : paused
              ? "paused"
              : open
                ? "open"
                : connecting
                  ? "connecting"
                  : stops.length
                    ? "waiting"
                    : "idle",
        );
        expect(link.ready).toBe(ended ? 0 : ready);
        expect(wire.starts).toBe(starts);
        expect(n.value.getSnapshot()).toBe(value);
        expect(n.status.getSnapshot().freshness === "current").toBe(current);
        expect(actual).toEqual(expected);
        let leases = 0;
        for (let j = 0; j < starts; j++) {
          const attempt = wire.at(j);
          leases += attempt.joins.length - attempt.leaves;
          expect(attempt.stops).toBe(j === starts - 1 && (open || connecting) ? 0 : 1);
        }
        expect(leases).toBe(joined ? 1 : 0);
        expect(options.clock.pending()).toBeLessThanOrEqual(ended || paused ? 0 : 1);
      }
    }),
    { seed: 8127, numRuns: 300 },
  );
});
