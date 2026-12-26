# Changelog

## 0.2.0

You can keep your 0.1.0 imports and listeners. There are no breaking changes or new runtime dependencies.

- Listen on a Socket.IO socket your app already owns. Pass a factory instead to let eventradio open and reconnect it. Use the same rules for rooms, login and heartbeats as on a WebSocket.
- Poll one request at a time. Choose the next delay from each answer, honor `Retry-After` and keep a cursor or an ETag. You can switch to server-sent events without changing listeners.
- Pass `lifecycle` to `createClient` to follow a page or React Native app into the background and check connections on return.
- Forward push hints from your service worker to open windows. Each page accepts only hints for its login. Use them to check for changes, not as the changes themselves.
- Batch events into one invalidation of matching TanStack Query 5 keys. Ask Query to refresh eligible active queries after a break even if no new event arrives.
- Read a store through an `update` channel without taking over its lifetime. Report freshness separately from the value.
- Check your own adapter with `checkAdapter`. Register the named checks with your test runner.

## 0.1.0

- Receive typed events from WebSockets, server-sent events and local code in one client. Each source connects and retries independently. Bring your own message format or write an adapter for another source.
- Share a subscription across listeners. Read the latest value and see whether it is current, stale or unknown. Use `latest` when each message replaces the whole value and `keyed` for separate rooms or symbols.
- Read credentials on every attempt, wait for the server to be ready and choose which failures end retries. Pause and resume a session or end it on logout.
- Use `useEvent`, `useValue` and `useStatus` in React. Slow down a busy display without skipping calls to event listeners.
- Test connection failures, late answers and retries with `testSource` and `fakeClock`. The package has no runtime dependencies. React is an optional peer.

This release has no Socket.IO, push, polling, sequence checks, reordering or replay. Fetch a fresh copy after a break if your server only sends changes.
