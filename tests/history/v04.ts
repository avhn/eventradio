import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { schema } from "eventradio/schema";
import { same } from "./check.js";

const decode = schema({
  "~standard": {
    version: 1,
    vendor: "History",
    validate: (input) =>
      typeof input === "string"
        ? { value: input.length }
        : { issues: [{ message: "Enter text." }] },
  },
});
const bus = local({ label: latest(decode) });
const live = createClient({ form: bus.source });
let seen = "";
live.events.form.label.on((n) => (seen = n.toFixed()));
try {
  bus.raw("label", "ready");
  same(seen, "5");
} finally {
  live.end();
}
