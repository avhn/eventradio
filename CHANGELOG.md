# Changelog

## 0.1.0

- Receive typed events from WebSockets, server-sent events and local code in one client. Each source connects and retries independently. Bring your own message format or write an adapter for another source.
- Share a subscription across listeners. Read the latest value and see whether it is current, stale or unknown. Use `latest` when each message replaces the whole value and `keyed` for separate rooms or symbols.
- Read credentials on every attempt, wait for the server to be ready and choose which failures end retries. Pause and resume a session or end it on logout.
- Use `useEvent`, `useValue` and `useStatus` in React. Slow down a busy display without skipping calls to event listeners.
- Test connection failures, late answers and retries with `testSource` and `fakeClock`. The package has no runtime dependencies. React is an optional peer.

This release has no Socket.IO, push, polling, sequence checks, reordering or replay. Fetch a fresh copy after a break if your server only sends changes.
