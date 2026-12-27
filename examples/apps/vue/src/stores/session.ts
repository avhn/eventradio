import { defineStore } from "pinia";
import { computed, reactive, ref, shallowRef } from "vue";
import type { Options } from "eventradio";
import { page } from "eventradio/resume";
import { readMessage, type Room } from "../../shared/chat.ts";
import { createAuth, requestLogin, requestLogout, type Auth } from "../auth.ts";
import { createLive, type Live } from "../live.ts";

export interface Settings {
  /** The origin of the server. */
  readonly base: string;
  readonly options?: Options;
}

interface Current {
  readonly name: string;
  readonly rooms: readonly Room[];
  readonly auth: Auth;
  readonly live: Live;
}

/** Who is signed in, which room is open and what has been typed but not sent. */
export const useSession = defineStore("session", () => {
  let settings: Settings = {
    base: typeof location === "undefined" ? "" : location.origin,
  };
  const current = shallowRef<Current>();
  const room = ref("");
  const drafts = reactive<Record<string, string>>({});
  const renewing = ref(false);
  /** The person whose login ran out and who has not signed in again. */
  const expired = ref("");
  // The person the room and the drafts belong to.
  let owner = "";
  // Only the newest sign-in that is still wanted may replace the current login.
  let attempt = 0;

  function configure(next: Settings) {
    settings = next;
  }

  function forget() {
    for (const key of Object.keys(drafts)) delete drafts[key];
    room.value = "";
    owner = "";
  }

  /** End the client first: nothing from the old login can reach the screen afterwards. */
  function close() {
    const old = current.value;
    current.value = undefined;
    renewing.value = false;
    old?.live.end();
    return old;
  }

  function expire(auth: Auth) {
    if (current.value?.auth !== auth) return;
    expired.value = current.value.name;
    close();
  }

  /** Forget a sign-in that has not been answered yet. */
  function cancelSignIn() {
    attempt++;
  }

  async function signIn(name: string, password: string) {
    const turn = ++attempt;
    const login = await requestLogin(settings.base, name, password);
    if (turn !== attempt) {
      // Nobody will use this login. If the server cannot be told, it expires by itself.
      requestLogout(settings.base, login).catch(() => {});
      return;
    }
    close()
      ?.auth.signOut()
      .catch(() => {});
    // Drafts survive an expired login, but never pass to another person.
    if (owner !== login.name) forget();
    owner = login.name;
    expired.value = "";
    const auth: Auth = createAuth(settings.base, login, {
      lost: () => expire(auth),
      renewing(busy) {
        if (current.value?.auth === auth) renewing.value = busy;
      },
    });
    const live = createLive(settings.base, auth, {
      lifecycle: page({ pauseAfterMs: 30_000 }),
      ...settings.options,
    });
    current.value = { name: login.name, rooms: login.rooms, auth, live };
    if (!login.rooms.some((r) => r.id === room.value)) room.value = login.rooms[0]?.id ?? "";
  }

  async function signOut() {
    const old = close();
    forget();
    expired.value = "";
    // The screen is already empty. If the server cannot be told, the token expires by itself.
    await old?.auth.signOut().catch(() => {});
  }

  async function send() {
    const to = room.value;
    const active = current.value;
    const text = drafts[to]?.trim();
    if (!active || !text) return;
    const response = await active.auth.request("/api/messages", { room: to, text });
    if (!response.ok) throw new Error("The message was not sent.");
    const posted = readMessage(await response.json());
    if (current.value !== active) return;
    // Keep whatever was typed while the request was running.
    if (drafts[to]?.trim() === text) drafts[to] = "";
    return posted;
  }

  function markRead(to: string, seq: number) {
    // A lost mark is sent again with the next message or visit.
    current.value?.auth.request("/api/read", { room: to, seq }).catch(() => {});
  }

  async function demo(action: "expire" | "end" | "outage" | "reply") {
    const active = current.value;
    if (!active) return;
    const response = await active.auth
      .request("/api/demo", { action, room: room.value })
      .catch(() => null);
    // This reply confirms the login ended even if there is no socket to close.
    if (action === "end" && response?.ok) expire(active.auth);
  }

  return {
    name: computed(() => current.value?.name),
    rooms: computed(() => current.value?.rooms ?? []),
    events: computed(() => current.value?.live.events.chat),
    status: computed(() => current.value?.live.status.chat),
    room,
    drafts,
    renewing,
    expired,
    configure,
    signIn,
    cancelSignIn,
    signOut,
    send,
    markRead,
    demo,
  };
});
