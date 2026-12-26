import { expectTypeOf } from "bun:test";
import { type } from "arktype";
import { createClient, keyed, latest, type Channel } from "eventradio";
import { local } from "eventradio/local";
import { useValue } from "eventradio/react";
import { schema } from "eventradio/schema";
import { testSource } from "eventradio/testing";
import * as v from "valibot";
import { z } from "zod";

const zod = z.object({
  id: z.string().brand<"Item">(),
  count: z.string().transform(Number),
  note: z.string().optional(),
  active: z.boolean().default(true),
  flag: z.union([z.literal("new"), z.literal("read")]),
});
const valibot = v.object({
  id: v.pipe(v.string(), v.brand("Item")),
  count: v.pipe(v.string(), v.transform(Number)),
  note: v.optional(v.string()),
  active: v.optional(v.boolean(), true),
  flag: v.union([v.literal("new"), v.literal("read")]),
});
const ark = type({
  id: type("string").brand("Item"),
  count: "string.integer.parse",
  "note?": "string",
  active: "boolean = true",
  flag: "'new' | 'read'",
});

const wire = testSource({
  item: keyed(latest(schema(zod))),
  change: latest(schema(valibot)),
  notify: schema(ark),
  unchecked: schema(z.any()),
});
const live = createClient({ desk: wire.source });
const { item, change, notify, unchecked } = live.events.desk;
expectTypeOf(item("A")).toEqualTypeOf<Channel<z.output<typeof zod>>>();
expectTypeOf(change).toEqualTypeOf<Channel<v.InferOutput<typeof valibot>>>();
expectTypeOf(notify).toEqualTypeOf<Channel<typeof ark.infer>>();
expectTypeOf(unchecked).toEqualTypeOf<Channel<unknown>>();

const update = z.union([z.object({ note: z.string() }), z.object({ count: z.number() })]);
expectTypeOf(schema(update)).returns.toEqualTypeOf<z.output<typeof update>>();
expectTypeOf(schema(z.any())).returns.toBeUnknown();

// A validator selected at runtime can have more than one output type.
declare const selected: typeof zod | typeof ark;
expectTypeOf(schema(selected)).returns.toEqualTypeOf<z.output<typeof zod> | typeof ark.infer>();
const mixed = schema({
  "~standard": {
    version: 1,
    vendor: "demo",
    validate: (raw) => (typeof raw === "number" ? { value: raw } : { value: String(raw) }),
  },
});
expectTypeOf(mixed).returns.toEqualTypeOf<number | string>();

// Standard Schema can describe the output even when this implementation only returns issues.
declare const types: { readonly input: string; readonly output: number };
const unavailable = schema({
  "~standard": {
    version: 1,
    vendor: "demo",
    types,
    validate: () => ({ issues: [{ message: "Not available." }] }),
  },
});
expectTypeOf(unavailable).returns.toBeNumber();

// A failed validation can preserve the rejected input alongside its issues.
const length = schema({
  "~standard": {
    version: 1,
    vendor: "demo",
    types,
    validate: (raw) =>
      typeof raw === "string"
        ? { value: raw.length }
        : { issues: [{ message: "Expected text." }], value: raw },
  },
});
expectTypeOf(length).returns.toBeNumber();
const lengths = local({ size: latest(length) });
const size = createClient({ feed: lengths.source }).events.feed.size;
size.on((value) => value.toFixed());
expectTypeOf(size.value.getSnapshot()).toEqualTypeOf<number | undefined>();
const useSize = () => useValue(size);
expectTypeOf(useSize).returns.toEqualTypeOf<number | undefined>();
// @ts-expect-error A failure's value is never published.
lengths.emit("size", "wrong");

const inconsistent = schema({
  "~standard": { version: 1, vendor: "demo", types, validate: () => ({ value: "text" }) },
});
expectTypeOf(inconsistent).returns.toEqualTypeOf<number | string>();

const bus = local({ count: schema(z.string().transform(Number)) });
bus.raw("count", "7");
bus.emit("count", 7);
// @ts-expect-error The wire representation is not the decoded event.
bus.emit("count", "7");
// @ts-expect-error An ordinary string is not a checked item identifier.
wire.emit("item", ["A"], { id: "A", flag: "new", active: true, count: 1 });
// @ts-expect-error There is no third flag.
change.on((event) => event.flag === "sent");
// @ts-expect-error An optional note can be absent.
notify.on((event) => event.note.trim());
// @ts-expect-error Undefined is reserved for a missing snapshot.
latest(schema(z.undefined()));
// @ts-expect-error A parser alone is not a Standard Schema.
schema({ parse: Number });
// @ts-expect-error Other versions can use incompatible validation results.
schema({ "~standard": { version: 2, vendor: "demo", validate: () => ({ value: 1 }) } });
