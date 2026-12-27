import * as SecureStore from "expo-secure-store";
import type { Vault } from "./controller";
import { readCredentials } from "./credentials";

const slot = "tidebook.signin";

/** The Keychain on iOS and encrypted storage on Android. */
export const vault: Vault = {
  load: async () => readCredentials(await SecureStore.getItemAsync(slot)),
  save: (credentials) => SecureStore.setItemAsync(slot, JSON.stringify(credentials)),
  clear: () => SecureStore.deleteItemAsync(slot),
};
