# Ordered events

Run this example without a server. The first visit has number 1, the second has number 2, and so on. Visit 42 arrives twice while the app waits for the count at 41.

```ts
import { createClient } from "eventradio";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";

function number(raw: unknown) {
  if (typeof raw !== "number") throw new Error("gate.visit: Send a visit number.");
  return raw;
}

const gate = local({
  visit: ordered({
    mode: "dense",
    decode: number,
    position: (n) => n,
    snapshot: () => Promise.resolve(41),
    readSnapshot(raw) {
      const at = number(raw);
      return { at, state: at };
    },
    apply: (count) => count + 1,
  }),
});
const live = createClient({ gate: gate.source });
const { visit } = live.events.gate;
visit.on((n) => console.log(n, visit.value.getSnapshot()));
gate.raw("visit", 42);
gate.raw("visit", 42);
```

The listener prints `42` and `{ at: 42, state: 42 }` once. The snapshot sets the starting count without calling the listener. The first 42 adds one. The second 42 adds nothing.

For a WebSocket with a snapshot and history over HTTP, see the [trade volume recipe](recipes.md#numbered-trades). There the position counts trades and the state adds up their volumes.

If your server uses [eventradio/server](server.md#history-and-recovery), the hub confirms joins, numbers the changes and serves snapshots and history. You still choose a rule and write the client's two requests. The server rules below are for other servers.

## Choose a rule

Suppose the last accepted position is 41 and the next message says 47. What does the server promise **for this channel**?

| Mode         | Server promise                              | What happens at 47                                                                                                                      |
| ------------ | ------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `dense`      | Each position is one more than the last.    | The channel holds 47 and asks the server to fill the gap.                                                                               |
| `linked`     | Each event names its immediate predecessor. | If `previous(event)` returns 41, the channel can apply 47 directly to a current value. If it returns 46, the channel needs to catch up. |
| `increasing` | Newer events have higher positions.         | The channel accepts 47 and drops a later 46 or 47. It cannot tell whether anything is missing.                                          |

In `increasing` mode pass only `mode`, `decode` and `position`. The value is the last accepted event. Its freshness is `unknown` on delivery and never `current`. If the server sends no positions, use a plain decoder. Use `latest` instead if each event replaces the entire value.

## Read changes and state separately

In `dense` and `linked` modes, `channel.on` receives each accepted change in order, including changes from replay. `channel.value.getSnapshot()` returns `undefined` before the first value, then `{ at, state }`. Subscribe to `value` to see replacements too. A second listener shares the same state and requests. It does not receive earlier changes.

`decode` checks a live or replayed change. In an [inline linked rule](api.md#order), put `decode` before `previous` and `position` so TypeScript can infer the change type. Alternatively, annotate the decoder input as `raw: unknown`. `readSnapshot` checks a full response and returns the pair. Put it before `apply` to infer the state. In `apply(state, change)`, return the new state without changing either argument. All three functions run synchronously. Keep side effects out of `apply`.

Check `channel.status.getSnapshot().freshness` before showing a total. A change can reach `on` while the channel is still `recovering`. Subscribe to `status` too. Freshness can become `current` without another value change.

## Subscribe before reading

The hub does this for you. Another server has to keep this order.

1. The app subscribes with `on` or `value.subscribe`. The server starts covering new changes for this subscription. It must deliver them or signal a break.
2. Confirm that subscription before sending data. With [channels](api.md#channels), answer `{"join":"trade","key":"NOVA","id":7}` with `{"type":"joined","id":7}`. Echo the actual id, not just the name. In a custom adapter call `sink.joined()` only when coverage starts.
3. Only then does eventradio request a snapshot or replay. The server must read a consistent value at least as new as the start of that request. A snapshot includes every change through its position. Return the state and position together.
4. Live changes wait for the answer. The channel skips changes already in the snapshot or replay and applies the next ones in order. It checks again after each rejoin, even on a quiet connection.

The default WebSocket protocol assumes coverage starts when the socket opens. It sends no join and waits for no reply. If the server starts forwarding later, import `channels` from `eventradio/websocket` and pass `{ protocol: channels }` as the third argument to `webSocket`. For a different wire format, use a custom protocol that waits for confirmation.

Reading first and subscribing second can lose a change between the two steps. A successful connection alone cannot close that gap. Silence cannot reveal a lost final event. If the server can silently drop it, check the latest position separately rather than relying on this guarantee.

## Number the same stream on every path

The hub numbers each channel on its own. An [event stream](server.md#event-streams) has one position for all its events.

Use the same account, event and filter for the subscription, snapshot and history. A sequence shared by all symbols is not dense after filtering to one symbol. Number each symbol separately or subscribe to the whole sequence.

A [position](api.md#position) is a nonnegative safe integer or `{ epoch, seq }` with two such integers. `41` means `{ epoch: 0, seq: 41 }`. Compare the epoch first. If numbering restarts, increase the epoch. A lower number alone looks like an old event. A higher epoch requires a new snapshot in dense and linked modes.

The same position must always mean the same change. The client does not compare payloads for equality. In linked mode return the exact previous position in the same epoch, for example `previous: change => change.after`. Two changes cannot have the same predecessor. On reset, a snapshot can start at `{ epoch: 1, seq: 0 }`. The first linked change can be `{ epoch: 1, seq: 1 }` with that snapshot position as its predecessor. A linked change at sequence zero cannot name a strictly earlier position in the same epoch.

## Fill a gap

Suppose the app has a total of 100 at 41. Trade 43 arrives before 42. The total stays visible as `stale`. The channel holds 43. If the app supplied `replay`, it can answer the request after 41 with this page:

```ts
import type { Replay } from "eventradio/ordered";

const page: Replay = {
  head: 43,
  end: 43,
  items: [
    { seq: 42, volume: 20 },
    { seq: 43, volume: 5 },
  ],
};
```

The handler sees 42 and 43 once each. The total becomes 125. If there is no replay or history has expired, the channel asks for a snapshot instead. A snapshot at 43 with total 125 gives the same value without either handler call. Use a separate operation id for effects that must not repeat across logins or restarts.

For longer histories, return one [page of changes](api.md#eventradioordered) at a time:

- `after` is the last accepted position. `through` is the highest position known when this request started. On the first page, choose `head >= through`. Keep it fixed for the rest of the pages, even as live events arrive.
- Include every raw change after `after` through `end`. Each page must stand on its own. A live copy cannot fill a hole in a page. `end` is the position of the last included change on a nonempty page. A nonfinal page must satisfy `after < end < head` and supply a nonempty `next` token. The next request carries that token, the same `head` and the new `after`.
- Omit `next` when `end` equals `head`. An empty page can confirm that `after` already equals `head`. Do not replay across epochs.

For example, the first request has `after: 41` and `through: 43`. The server returns `head: 43`, `end: 42`, change 42 and `next: "second"`. If live change 46 arrives, the next request has `after: 42`, `through: 46`, `head: 43` and `next: "second"`. Return only change 43 with `head: 43` and `end: 43`. A later request can cover 44 through 46.

Each checked page can update the value while it is stale. The channel becomes `current` only after it covers the head and every known later change. If another gap remains, it asks again.

The channel can read up to 256 pages in a row. A new gap during recovery does not reset the count. If page 256 still has a `next` token or the waiting live changes leave another gap, the channel reports `recovery`, waits with the usual backoff and asks for a snapshot. It keeps the last verified state and the highest position it must reach.

## Resume from saved state

Save the validated pair together, not just the position. Keep it separate for each account and channel. Return it from `seed(key)` on the first join. The app sees it as stale until replay or a snapshot confirms coverage. The seed never goes to `on`.

A release clears the value but keeps the known positions for this session. A new subscription then needs a snapshot. If a [checked Socket.IO room](recipes.md#confirming-a-room-with-a-callback) is denied, the channel also skips `seed` for the rest of this session, even if it never read the saved pair. Call `live.end()` before switching users. Late replies from the old login cannot update the new one.

## Handle failures

Read credentials for each [request](api.md#recovery). Pass its `signal` to the request and cap the response as you read it. Leave room in `limits` for incoming events and a continuation token. The [channel limits](architecture.md#limits) cover count, bytes and age. Supply `bytes(change)` if decoding expands an event.

- Throw on a temporary request failure to retry with backoff. Return `"refused"` only for permanent denial. That stops retries for the channel.
- Return `"expired"` from `replay` when history no longer reaches `after`. An expired or incomplete page leads to a snapshot. A snapshot cannot move the accepted position backwards.
- A bad live change, a failed `apply` or a channel overflow breaks coverage. The channel rejoins and requests a fresh snapshot. An old reply cannot repair the break. Use a [trace](debugging.md) to see which path it took.
