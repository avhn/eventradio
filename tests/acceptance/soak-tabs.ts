import { equal } from "node:assert/strict";
import type { Stop } from "eventradio";

/** Run tab elections in one process and count the resources left after logout.
 * @example
 * const browser = soakTabs();
 * try { browser.check(); } finally { browser.restore(); }
 */
export function soakTabs() {
  const restore: Stop[] = [];
  function replace(host: object, name: string, value: unknown) {
    const old = Object.getOwnPropertyDescriptor(host, name);
    Object.defineProperty(host, name, { configurable: true, value });
    restore.push(() => {
      if (old) Object.defineProperty(host, name, old);
      else Reflect.deleteProperty(host, name);
    });
  }
  const listeners = new Map<string, Set<EventListener>>();
  const page = {
    addEventListener(name: string, listener: EventListener) {
      if (!listeners.has(name)) listeners.set(name, new Set());
      listeners.get(name)!.add(listener);
    },
    removeEventListener(name: string, listener: EventListener) {
      listeners.get(name)?.delete(listener);
    },
  };
  const ports = new Set<Port>();
  class Port {
    onmessage?: (event: { data: unknown }) => void;
    constructor(readonly name: string) {
      ports.add(this);
    }
    postMessage(data: unknown) {
      for (const peer of ports) {
        if (peer === this || peer.name !== this.name) continue;
        const copy = structuredClone(data);
        queueMicrotask(() => {
          if (ports.has(peer)) peer.onmessage?.({ data: copy });
        });
      }
    }
    close() {
      ports.delete(this);
    }
  }
  const held = new Map<string, Stop>();
  const locks = {
    async request(
      name: string,
      options: LockOptions,
      grant: (lock: object | null) => Promise<void> | void,
    ) {
      await Promise.resolve();
      if (options.ifAvailable && held.has(name)) return grant(null);
      if (options.steal) held.get(name)?.();
      const lost = Promise.withResolvers<void>();
      const steal = () => lost.reject(new DOMException("Stolen", "AbortError"));
      held.set(name, steal);
      try {
        await Promise.race([grant({ name }), lost.promise]);
      } finally {
        if (held.get(name) === steal) held.delete(name);
      }
    },
  };
  replace(globalThis, "window", page);
  replace(globalThis, "document", page);
  replace(globalThis, "BroadcastChannel", Port);
  replace(navigator, "locks", locks);
  return {
    checkOwner() {
      equal(ports.size, 1);
    },
    check() {
      for (const set of listeners.values()) equal(set.size, 0);
      equal(ports.size, 0);
      equal(held.size, 0);
    },
    restore() {
      for (const reset of restore.reverse()) reset();
    },
  };
}
