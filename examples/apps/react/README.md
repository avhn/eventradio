# Depot board

A small operations board built with Vite, React, TanStack Query and eventradio. Two invented
accounts see the orders and the courier budget of their depot.

## Run it

```sh
bun install
bun run dev
```

Open http://localhost:5173 and sign in as Noor or Tomas with `depot-demo`. One command starts the
demo server (port 8787) and Vite. The demo controls expire or end the session, cut the line and
act as a colleague. Open a second tab to see both share one connection. Leave a tab for 15 seconds
to see it pause.

```sh
bun run test       # real client and server over a local port, offline
bun run typecheck
bun run build      # the developer panel is not part of this build
```

## Where to look

| File                 | What it shows                                                                 |
| -------------------- | ----------------------------------------------------------------------------- |
| `shared/events.ts`   | The event map: a notification, and two states with `eventradio/ordered`       |
| `server/app.ts`      | `eventradio/server` with history, sign-in on the first frame, close code 4401 |
| `src/live.ts`        | One client per sign-in: token renewal, `eventradio/tabs`, the page lifecycle  |
| `src/sessions.ts`    | What a sign-in may do, and how all of it ends with that sign-in               |
| `src/App.tsx`        | A fresh client and query cache for every sign-in                              |
| `src/Orders.tsx`     | An event that makes a list load again (`eventradio/query`)                    |
| `src/Connection.tsx` | What the user reads while the line is down or the tab is away                 |

## Before you copy it

- The server keeps everything in memory and has one password. Use real authentication, HTTPS and
  an origin check.
- Tokens are in `localStorage` to keep the example short. A cookie the page cannot read is safer.
- The connection phase does not say whether the device has a network. `src/Connection.tsx` asks
  the browser before it tells the user so.
