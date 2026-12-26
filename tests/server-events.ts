import { numberedAmount } from "../examples/recipes/server-history.js";

/** The socket delivers an object. The stream delivers the same change as JSON text.
 * @example
 * const change = events.delta({ at: { epoch: 3, seq: 1 }, data: 25 });
 */
export const events = {
  /** Check the position and the amount on either transport. */
  delta(raw: unknown) {
    return numberedAmount(typeof raw === "string" ? JSON.parse(raw) : raw);
  },
};
