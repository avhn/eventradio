import { expect, test } from "bun:test";
import { compile, patience } from "./compile.js";

test(
  "a registered query tuple accepts only real keys from the app",
  async () => {
    const output = await compile([
      `
    import { QueryClient } from "@tanstack/query-core";
    import { refetch } from "eventradio/query";
    import type { Channel } from "eventradio";
    declare module "@tanstack/query-core" {
      interface Register { queryKey: readonly ["inbox", number] }
    }
    declare const channel: Channel<number>;
    const cache = new QueryClient();
    refetch(channel, cache, ["inbox", 1]);
    // @ts-expect-error This app does not use string ids.
    refetch(channel, cache, ["inbox", "1"]);
  `,
    ]);
    expect(output).toContain("No type errors");
  },
  patience,
);
