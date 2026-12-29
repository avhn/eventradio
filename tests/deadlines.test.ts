import { expect, test } from "bun:test";
import { inspect, type Control } from "../src/remote-batch.js";
import { owned } from "./helper.js";

const limits = { count: 1, bytes: 100, ageMs: 100 };

test("relay expect accepts safe wall times and omission but durations stay whole", () => {
  for (const item of [
    ["expect"],
    ["expect", -0.5],
    ["expect", 0.5],
    ["expect", Number.MAX_SAFE_INTEGER],
  ] satisfies Control[]) {
    expect(inspect(item, limits, 1)).toBe(Infinity);
    expect(inspect(["batch", [item]], limits, 1)).toBe(Infinity);
  }
  expect(inspect(["retryAfter", 0.5, "now"], limits, 1)).toBe("decode");
});

test("unsafe deadlines fail locally and in both relay envelopes", () => {
  for (const at of [NaN, Infinity, -Infinity, 2 ** 53, -(2 ** 53)]) {
    const item: Control = ["expect", at];
    expect(inspect(item, limits, 1)).toBe("decode");
    expect(inspect(["batch", [item]], limits, 1)).toBe("decode");
    const { attempts, live, status } = owned(() => ({ start() {}, stop() {} }));
    attempts[0]!.ready(() => () => {}).expect(at);
    expect(status().phase).toBe("waiting");
    live.end();
  }
});
