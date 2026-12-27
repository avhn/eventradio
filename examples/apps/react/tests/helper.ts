// A real server on a free port, and a memory in place of the browser's storage.
export function memoryStorage() {
  const items = new Map<string, string>();
  return {
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  };
}

export async function until(done: () => boolean, what: string) {
  const deadline = Date.now() + 4000;
  while (!done()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}.`);
    await Bun.sleep(10);
  }
}

// Keeps the server's replies to one path until the test lets each of them through.
export function gate(path: string) {
  const held: (() => void)[] = [];
  let holding = false;
  return {
    held,
    hold: () => void (holding = true),
    open: () => {
      holding = false;
      for (const release of held.splice(0)) release();
    },
    load: async (url: string, init?: RequestInit) => {
      const response = await fetch(url, init);
      if (holding && new URL(url).pathname === path)
        await new Promise<void>((release) => held.push(release));
      return response;
    },
  };
}
