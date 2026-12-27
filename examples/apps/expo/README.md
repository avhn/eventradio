# Tidebook

A small market app for iOS, Android and the web, built with Expo and `eventradio`. It has 480
invented companies, a watch list, orders that fill in steps and push hints. A local server with
invented data runs beside it.

## Run

```sh
bun install
bun run dev          # market server on 127.0.0.1:8787, then Expo. Press w, i or a.
```

Sign in as `ada` or `ben` with the password `demo`. The server keeps everything in memory.

On a phone, make the server listen on your network and tell the app where it is. Use this only on
a network you trust: the traffic is not encrypted.

```sh
HOST=0.0.0.0 EXPO_PUBLIC_SERVER_URL=http://192.168.1.20:8787 bun run dev
```

## Check

```sh
bun run test         # the app's logic against a real server on a free port
bun run typecheck
bun run build        # the web build, in dist/
```

## Where to look

| Topic                                                          | File                  |
| -------------------------------------------------------------- | --------------------- |
| Login frame, token renewal, heartbeat, order history           | `src/market.ts`       |
| One sign-in: client, watch list, push hints                    | `src/session.ts`      |
| Sign in, switch user, sign out, expired sign-in                | `src/controller.ts`   |
| AppState and network return (native), page lifecycle (web)     | `src/lifecycle*.ts`   |
| Secure store (native), session storage (web)                   | `src/vault*.ts`       |
| Rows subscribe only while the list keeps them mounted          | `src/ui/PriceRow.tsx` |
| What the user reads while connecting, offline or in background | `src/copy.ts`         |

"Try failures" at the bottom drops the connection, expires the access token, ends the sign-in or
sends a test hint. Remove it, and the `/demo` routes, in a real app.

Prices are only the latest value, so a row shows "last known" until a new one arrives. Orders use
numbered history, so fills made while you were away are there when you return. A push hint carries
two opaque identifiers. The app asks the server about the order before it says anything.

## Not tried

- Nothing was run on a phone or a simulator. Metro bundles both native targets, which shows that
  the imports resolve and nothing more. AppState, the secure store, the network listener,
  notifications, screen readers and large text still need a device.
- No real push was sent. Remote push needs a development build and your own push service. Expo Go
  on Android does not support remote notifications.
- The web sign-in is kept in session storage. A real site should use an HttpOnly cookie.
