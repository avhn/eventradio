// A real server on a free port and the app's own logic, without a screen.
import { spyOn } from "bun:test";
import { native } from "eventradio/resume";
import type { Credentials } from "../src/api";
import { createController, type Vault } from "../src/controller";
import { startServer, type ServerOptions } from "../server/app";

export async function until(ready: () => unknown, what: string) {
  const end = Date.now() + 4000;
  while (!ready()) {
    if (Date.now() > end) throw new Error(`Timed out waiting for ${what}.`);
    await Bun.sleep(10);
  }
}

/** Holds back the first matching request, or its answer, until release() is called. */
export function hold(
  url: string,
  method: string,
  when: "request" | "answer",
  instead?: () => Response,
) {
  const real = globalThis.fetch;
  const reached = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  let held = false;
  const spy = spyOn(globalThis, "fetch").mockImplementation((async (
    input: Parameters<typeof fetch>[0],
    init?: RequestInit,
  ) => {
    if (held || input !== url || (init?.method ?? "GET") !== method) return real(input, init);
    held = true;
    const answer = when === "answer" ? await real(input, init) : undefined;
    reached.resolve();
    await gate.promise;
    return answer ?? instead?.() ?? real(input, init);
  }) as typeof fetch);
  return {
    reached: reached.promise,
    release: () => gate.resolve(),
    restore() {
      gate.resolve();
      spy.mockRestore();
    },
  };
}

export function memoryVault(): Vault & { saved: Credentials | null } {
  const vault = {
    saved: null as Credentials | null,
    load: () => Promise.resolve(vault.saved),
    save: (credentials: Credentials) => Promise.resolve(void (vault.saved = credentials)),
    clear: () => Promise.resolve(void (vault.saved = null)),
  };
  return vault;
}

/** Stands in for React Native's AppState. */
function appState() {
  const listeners = new Set<(state: string) => void>();
  const state = {
    currentState: "active",
    addEventListener: (_: "change", receive: (state: string) => void) => {
      listeners.add(receive);
      return { remove: () => void listeners.delete(receive) };
    },
    to: (next: string) => {
      state.currentState = next;
      for (const receive of listeners) receive(next);
    },
  };
  return state;
}

export function harness(options: ServerOptions = {}, vault = memoryVault()) {
  const server = startServer({ port: 0, tickMs: 0, ...options });
  const state = appState();
  const receivers = new Set<(raw: unknown) => void>();
  const controller = createController({
    server: server.url,
    vault,
    lifecycle: native(state, { pauseAfterMs: 0 }),
    hints(receive) {
      receivers.add(receive);
      return () => void receivers.delete(receive);
    },
  });
  const session = () => {
    const current = controller.state.get().session;
    if (!current) throw new Error("Nobody is signed in.");
    return current;
  };
  return {
    server,
    vault,
    controller,
    session,
    app: state,
    notify: (raw: unknown) => {
      for (const receive of receivers) receive(raw);
    },
    listeningForHints: () => receivers.size,
    signIn: async (name = "ada") => {
      await controller.signIn(name, "demo");
      await until(() => session().live.status.market.getSnapshot().phase === "open", "connection");
      await until(() => session().instruments.get(), "instruments");
      return session();
    },
    stop: async () => {
      controller.state.get().session?.end();
      await server.stop();
    },
  };
}
