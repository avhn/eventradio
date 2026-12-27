import type { Vault } from "./controller";
import { readCredentials } from "./credentials";

const slot = "tidebook.signin";

// A browser has no secure store. This lasts as long as the tab, and any script on the page can
// read it. A real site would keep the sign-in in an HttpOnly cookie instead.
export const vault: Vault = {
  load: () => Promise.resolve(readCredentials(sessionStorage.getItem(slot))),
  save: (credentials) => Promise.resolve(sessionStorage.setItem(slot, JSON.stringify(credentials))),
  clear: () => Promise.resolve(sessionStorage.removeItem(slot)),
};
