import type { Credentials } from "./api";
import { object } from "./wire";

/** Anything that is not a whole sign-in counts as none. */
export function readCredentials(text: string | null): Credentials | null {
  if (!text) return null;
  try {
    const value: unknown = JSON.parse(text);
    if (
      object(value) &&
      object(value.account) &&
      typeof value.account.id === "string" &&
      typeof value.account.name === "string" &&
      typeof value.audience === "string" &&
      typeof value.refresh === "string"
    ) {
      const account = { id: value.account.id, name: value.account.name };
      return { account, audience: value.audience, refresh: value.refresh };
    }
  } catch {
    // Damaged text is not a sign-in.
  }
  return null;
}
