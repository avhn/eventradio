import type { Stop } from "eventradio";
import { native, type NativeState } from "eventradio/resume";

type Network = {
  /** Listen for the current connection and later changes. */
  readonly addEventListener: (
    read: (state: {
      /** A missing reading is not a network return. */
      readonly isConnected: boolean | null;
    }) => void,
  ) => Stop;
};

/** Pass AppState and the default export of @react-native-community/netinfo.
 * @example
 * import { createClient } from "eventradio";
 * declare const AppState: NativeState;
 * declare const NetInfo: Network;
 * const live = createClient({}, { lifecycle: phone(AppState, NetInfo) });
 * live.end();
 */
export function phone(AppState: NativeState, NetInfo: Network) {
  return native(AppState, {
    pauseAfterMs: 15000,
    onOnline(wake) {
      let offline = false;
      return NetInfo.addEventListener(({ isConnected }) => {
        if (isConnected === null) return;
        if (offline && isConnected) wake();
        offline = !isConnected;
      });
    },
  });
}
