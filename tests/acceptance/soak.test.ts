import { expect, test } from "bun:test";
import { faultRun } from "./fault-run.js";

for (const seed of [17, 97, 9217, 0xabcdef]) {
  test(`six feeds survive login changes and network faults (seed ${seed})`, async () => {
    const counts = await faultRun(seed, 3000);
    for (const [fault, count] of Object.entries(counts)) expect(count, fault).toBeGreaterThan(0);
  });
}
