import { positive } from "./time.js";

// A missing key and an empty key are different channels. Names can contain any separator.
export function address(event: string, key: string | undefined) {
  return `${event.length}:${event}${key === undefined ? "" : `:${key}`}`;
}

// URL search parameters replace lone surrogates. In Unicode mode a pair is one code point.
const surrogate = /[\ud800-\udfff]/u;

export function recoverable(event: string, key: string | undefined) {
  return !!event && !surrogate.test(event) && !surrogate.test(key ?? "");
}

export function fits(text: string, limit: number) {
  return text.length <= limit && (text.length * 3 <= limit || bytes(text) <= limit);
}

export function bytes(text: string) {
  return new TextEncoder().encode(text).length;
}

export function record(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

export function command(frame: string) {
  const value: unknown = JSON.parse(frame);
  if (!record(value)) return;
  const { id, key, join, leave } = value;
  const event = join ?? leave;
  if (
    typeof event === "string" &&
    event &&
    (join === undefined || leave === undefined) &&
    typeof id === "number" &&
    positive(id) &&
    (key === undefined || typeof key === "string") &&
    Object.keys(value).length === (key === undefined ? 2 : 3)
  )
    return { id, key, event, joining: join !== undefined };
}

export function encode(event: string, data: unknown) {
  try {
    const json = JSON.stringify(data);
    if (json !== undefined) return json;
  } catch {
    // A serializer's error can include the payload.
  }
  throw new TypeError(`server.${event}: Publish JSON data.`);
}
