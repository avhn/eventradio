import { createClient, keyed } from "eventradio";
import { pusher, type PusherOptions } from "eventradio/pusher";

const url = "wss://example.org/app/public";
const options: PusherOptions = {
  signIn: ({ socketId }) => ({ auth: socketId, user_data: '{"id":"42"}' }),
  authorize: ({ socketId, channel, signal }) => {
    if (signal.aborted) return "refused";
    return Promise.resolve({ auth: `${socketId}:${channel}` });
  },
};
const feed = pusher(
  url,
  { note: String, count: keyed(Number, (id: number) => `private-${id}`) },
  options,
);
const live = createClient({ feed });
live.events.feed.count(1).on((n) => n.toFixed());
live.events.feed.note.on((line) => line.trim());
// @ts-expect-error A channel id is a number here.
live.events.feed.count("1");
// @ts-expect-error A decoded count is not a string.
live.events.feed.count(1).on((line: string) => line.trim());
// @ts-expect-error Only declared event names exist.
void live.events.feed.other;
// @ts-expect-error Event decoders must be synchronous.
pusher(url, { line: () => Promise.resolve("line") });
// @ts-expect-error Authorization must return a signature or a decision.
pusher(url, { line: String }, { authorize: () => true });
// @ts-expect-error User data must be the exact signed string.
pusher(url, { line: String }, { signIn: () => ({ auth: "signed", user_data: { id: "42" } }) });
