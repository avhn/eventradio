import { expect, test } from "bun:test";
import fc from "fast-check";
import type { Replay } from "eventradio/ordered";
import { setupFeed } from "../ordered-feed.js";
import { input, values, runs, prototypes } from "./cases.js";

test("ordered accepts only decoded, contiguous changes within the page budget", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(
      input,
      fc.integer({ min: 0, max: 4 }),
      fc.integer({ min: 1, max: 6 }),
      async (sample, index, count) => {
        const raw = values(sample)[index];
        const items = Array.from({ length: count }, (_, i) => i + 1);
        for (const page of [
          raw,
          { head: raw, end: 1, items: [1] },
          { head: 1, end: raw, items: [1] },
          { head: 1, end: 1, items: raw },
          { head: 2, end: 2, items: [1, raw] },
          { head: count, end: count, items },
        ]) {
          const accepted: number[] = [];
          const feed = setupFeed({
            count: 4,
            bytes: 3072,
            seed: () => ({ at: 0, state: 0 }),
            read(value) {
              if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1)
                throw new TypeError("Check the change number.");
              accepted.push(value);
              return value;
            },
          });
          try {
            await feed.pages[0]!.send(page as Replay);
            expect(feed.changes.length).toBeLessThanOrEqual(3);
            for (const [i, n] of feed.changes.entries()) {
              expect(n).toBe(i + 1);
              expect(accepted).toContain(n);
            }
            if (page && typeof page === "object" && "items" in page && page.items === items) {
              expect(feed.changes).toEqual(count <= 3 ? items : []);
              if (count > 3) expect(accepted).toEqual([]);
            }
          } finally {
            feed.end();
          }
        }
        const feed = setupFeed({ snapshotsOnly: true });
        await feed.snapshots[0]!.send(raw);
        expect(feed.changes).toEqual([]);
        if (feed.state()) expect(Number.isSafeInteger(feed.state()!.at)).toBe(true);
        feed.end();
        unchanged();
      },
    ),
    runs(9107),
  );
}, 30000);
