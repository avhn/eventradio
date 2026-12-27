import { Platform } from "react-native";

function local() {
  if (Platform.OS === "web") return `http://${globalThis.location?.hostname ?? "localhost"}:8787`;
  // The Android emulator reaches the computer at this address.
  return `http://${Platform.OS === "android" ? "10.0.2.2" : "localhost"}:8787`;
}

/** The development server. A phone needs the address of your computer. */
export const server = (process.env.EXPO_PUBLIC_SERVER_URL as string | undefined) ?? local();
