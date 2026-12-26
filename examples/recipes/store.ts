import type { Store } from "eventradio";
import { fromStore } from "eventradio/store";

type Reading = {
  /** This is the last value reported by the device. */
  readonly level: number;
  /** The device clears this flag when it loses contact with the sensor. */
  readonly connected: boolean;
};

/** Keep the last level visible but stale while the sensor is offline.
 * @example
 * const borrow = (device: Store<Reading>) => sensor(device);
 */
export function sensor(device: Store<Reading>) {
  return fromStore(device, { current: (reading) => reading.connected });
}
