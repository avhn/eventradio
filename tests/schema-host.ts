import { latest, source } from "eventradio";
import { schema } from "eventradio/schema";
import { serveWorker } from "eventradio/worker";
import { z } from "zod";

serveWorker({
  inbox: source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            sink.joined();
            sink.receive({ labels: ["not-for-logs"] });
            return () => {};
          });
        },
        stop() {},
      }),
    },
    {
      update: latest(schema(z.object({ labels: z.array(z.number()) }))),
      pending: schema({
        "~standard": { version: 1, vendor: "demo", validate: () => Promise.resolve({ value: 1 }) },
      }),
      ordinary: (): number => {
        throw Object.assign(new TypeError("not-for-logs"), { hint: "not-for-logs" });
      },
    },
  ),
});
