# Plot Talk

A small chat for a community garden: rooms, who is there and unread counts. Vue 3, Pinia and eventradio, with a server that runs on Bun.

```sh
bun install
bun run dev
```

Open the printed address in two windows and sign in as two of Noor, Ivo and Tamsin. The passphrase is `sunflower`.

The demo controls at the bottom drop the connection, expire the access token or end the login, so that you can see what the person at the screen sees each time.

## What to read

| File                    | What it shows                                                      |
| ----------------------- | ------------------------------------------------------------------ |
| `src/live.ts`           | One eventradio client per login, with numbered channels            |
| `src/auth.ts`           | Token renewal shared by requests and the connection                |
| `src/stores/session.ts` | Sign in, switch of user, sign out and the draft in Pinia           |
| `src/components/`       | `useValue` and `useStatus` from `eventradio/vue`                   |
| `server/chat.ts`        | A hub from `eventradio/server` with history, permissions and login |

## How it behaves

| When                            | What happens                                                                           |
| ------------------------------- | -------------------------------------------------------------------------------------- |
| The connection drops            | Messages stay on screen, marked as possibly old. Missed ones arrive once on reconnect. |
| You post during a drop          | The message appears once HTTP confirms it. Replay uses the same id to avoid a copy.    |
| The access token expires        | The server closes with code 4001. The app renews the token and reconnects by itself.   |
| You end the login on the server | The sign-in form returns as soon as the server confirms, even during a drop.           |
| The login cannot be renewed     | The client ends and the sign-in form returns. The same person gets their draft back.   |
| Another person signs in         | The old client ends first. Rooms, messages and drafts are not carried over.            |
| The page stays hidden for 30 s  | The connection closes and you no longer count as present. It returns with the page.    |
| You sign out                    | The screen empties at once and the server forgets the login.                           |

## Checks

```sh
bun run typecheck
bun run test
bun run build
```

The tests mount the real page, start the real server on a free port and move a fake clock.

This is a demo. The server keeps everything in memory and knows three fixed accounts with one passphrase. A real service needs stored password hashes, HTTPS, an origin check, rate limits and a database behind the hub.
