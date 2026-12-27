import { expect } from "bun:test";
import fc from "fast-check";

const keys = fc.constantFrom(
  "__proto__",
  "constructor",
  "prototype",
  "hasOwnProperty",
  "toString",
  "event",
  "type",
  "id",
  "key",
  "data",
  "rows",
  "method",
  "params",
  "items",
  "radioMarker",
);
const atom = fc.constantFrom(
  null,
  false,
  true,
  -1,
  0,
  1,
  42,
  1.5,
  Number.MAX_SAFE_INTEGER + 1,
  "",
  "42",
  "note",
  "__proto__",
  "\0",
  "\ud800",
  "漢",
  "x".repeat(513),
);

const fields = fc.array(fc.tuple(keys, atom), { maxLength: 8 });
/** Generate arbitrary bytes, including broken UTF-8. */
export const octets = fc.array(fc.integer({ min: 0, max: 255 }), { maxLength: 40 });
/** Exercise delimiters and partial tokens along with Unicode text. */
export const fragments = fc.array(
  fc.constantFrom(
    "",
    "\r",
    "\n",
    "\r\n",
    "\x1e",
    "\0",
    "\ufeff",
    "字",
    "\ud800",
    "\u{10000}",
    "42",
    "id:",
    "data:",
    "retry:",
    "event:",
    "note",
    "__proto__",
    "constructor",
    "[",
    "]",
    "{",
    "}",
    '"',
    "&",
    "=",
    "%",
    "x",
  ),
  { maxLength: 12 },
);
/** Share the same scalar, object, text and byte cases across readers. */
export const input = fc.tuple(atom, fields, fragments, octets);

/** Include nested objects with own properties that shadow ordinary object methods. */
export function values([value, pairs, parts, bytes]: [
  unknown,
  [string, unknown][],
  string[],
  number[],
]) {
  const object: unknown = Object.fromEntries(pairs);
  return [
    value,
    object,
    parts.join(""),
    bytes,
    { ["__proto__"]: { radioMarker: true }, constructor: { prototype: object } },
  ];
}

/** Remember the common prototypes and return a check that nobody wrote to them. Call it inside
 * a test: Svelte replaces array methods in development as soon as another file loads it. */
export function prototypes() {
  const originals = [Object.prototype, Array.prototype, Function.prototype].map((target) => ({
    target,
    descriptors: Object.getOwnPropertyDescriptors(target),
    parent: Reflect.getPrototypeOf(target),
  }));
  return () => {
    for (const { target, descriptors, parent } of originals) {
      expect(Reflect.getPrototypeOf(target)).toBe(parent);
      expect(Object.getOwnPropertyDescriptors(target)).toStrictEqual(descriptors);
    }
  };
}

/** Set EVENTRADIO_FUZZ=long for ten times the normal sample count. */
export function runs(seed: number, numRuns = 64) {
  return { seed, numRuns: process.env.EVENTRADIO_FUZZ === "long" ? numRuns * 10 : numRuns };
}
