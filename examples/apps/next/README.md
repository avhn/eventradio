# Harbor Desk

A shared team inbox with notifications, built with Next.js (App Router) and eventradio.
The people and the messages are invented.

```sh
bun install
bun run dev        # the page and its server, on http://localhost:3000
bun run test       # offline, against a free local port
bun run typecheck
bun run build && bun run start
```

## What to look at

| File                | What it shows                                                        |
| ------------------- | -------------------------------------------------------------------- |
| `app/page.tsx`      | A server component. It renders without a connection.                 |
| `client/desk.tsx`   | The one `"use client"` boundary. Switching the user needs no reload. |
| `client/live.ts`    | One client per login: `sse` with an `ordered` inbox.                 |
| `client/session.ts` | Sign-in, expiry, switch and sign-out. Late answers are dropped.      |
| `client/status.ts`  | What the reader sees while the connection is not fine.               |
| `server/desk.ts`    | One numbered stream per person, made with `eventradio/server/sse`.   |
| `server/api.ts`     | The routes: stream, snapshot, missed changes and actions.            |

## The life of a session

Sign in, then open "Try it".

- **A teammate writes**: the message arrives in the first thread. If it is open, you see the
  message there. Otherwise the unread count rises and one notification shows the latest message.
- **Write a reply**: open another thread and come back. Each thread keeps its own draft.
- **Lose the connection**: the last messages stay, marked as such. Missed ones arrive once.
- **Deploy the server**: the event history is gone, so the browser reads the inbox again.
- **Expire my sign-in**: the client pauses and keeps the messages. Sign in again as the same
  person to reload the inbox without losing your open thread or drafts.
- **Switch or sign out**: the old client ends and the page forgets the selection, drafts and
  notifications. If the server misses the sign-out, the login still expires on its own.
- **Background**: after 30 seconds in a hidden tab the client pauses, and catches up on return.

## Before you copy it

- Sign-in has no password, and the "Try it" route is open to any signed-in user. Remove both.
- Logins, messages and history live in one process. Restarting it signs everybody out.
  With a database for logins and messages, a deploy only costs the browser one new snapshot.
  For several processes, give `createStream` a shared store.
- The login is kept in memory, so reloading the page signs you out.
- A refused channel forgets its values. That is why an expired login pauses instead.
