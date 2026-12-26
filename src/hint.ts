import type { Hint } from "./push.js";

/** Check a single identifier without coercing the input.
 * @example
 * const valid = identifier("login_7");
 */
export function identifier(value: unknown): value is string {
  return typeof value === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(value);
}

/** Copy just the two data properties. A native notification need not be plain JSON.
 * @example
 * const hint = readHint({ audience: "login_7", id: "D7" });
 */
export function readHint(raw: unknown): Hint | undefined {
  if (!raw || typeof raw !== "object") return;
  try {
    const audience: unknown = Object.getOwnPropertyDescriptor(raw, "audience")?.value;
    const id: unknown = Object.getOwnPropertyDescriptor(raw, "id")?.value;
    if (identifier(audience) && identifier(id)) return { audience, id };
  } catch {
    // A proxy can refuse inspection.
  }
}
