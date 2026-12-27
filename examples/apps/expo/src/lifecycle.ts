import * as Network from "expo-network";
import { native } from "eventradio/resume";
import { AppState } from "react-native";

/** Stay connected for a short visit to another app, then pause. Reconnect on return, and
 * retry at once when the network comes back. */
export const lifecycle = native(AppState, {
  pauseAfterMs: 5000,
  onOnline(wake) {
    let offline = false;
    const subscription = Network.addNetworkStateListener(({ isConnected }) => {
      if (isConnected === undefined) return;
      if (offline && isConnected) wake();
      offline = !isConnected;
    });
    return () => subscription.remove();
  },
});
