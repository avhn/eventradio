# Working on eventradio

This guide is for changing the repository. For using the package in an app, start with [llms.txt](llms.txt). The [architecture](docs/architecture.md) explains how one event reaches several listeners and what happens when a connection breaks.

## Where things are

| Path                                                         | Responsibility                                                           |
| ------------------------------------------------------------ | ------------------------------------------------------------------------ |
| `src/index.ts`, `src/types.ts`, `src/rules.ts`               | Core exports, public contracts, event rules and type inference           |
| `src/client.ts`, `src/source.ts`, `src/time.ts`              | Login lifetime, independent sources, deadlines and retries               |
| `src/channel.ts`, `src/dispatch.ts`, `src/list.ts`           | Acquiring and releasing channels, decoding, snapshots and listener calls |
| `src/websocket.ts`, `src/socket-io.ts`                       | Owned WebSockets and owned or borrowed Socket.IO namespaces              |
| `src/protocol.ts`                                            | Frames, readiness, routes, join answers and heartbeats for both sockets  |
| `src/graphql.ts`, `src/phoenix.ts`                           | GraphQL subscriptions and Phoenix channels, also Supabase Realtime       |
| `src/pusher.ts`, `src/signalr.ts`                            | Pusher protocol 7 and SignalR hubs                                       |
| `src/rooms.ts`, `src/socket-link.ts`                         | Shared channel answers and the owned socket of each protocol             |
| `src/address.ts`, `src/version.ts`                           | Addresses relative to the page and the version given to servers          |
| `src/sse.ts`, `src/parser.ts`                                | Streaming HTTP, resume ids and the event parser                          |
| `src/poll.ts`, `src/retry-after.ts`                          | Polling, cursors and the minimum wait shared with HTTP streams           |
| `src/resume.ts`, `src/client.ts`                             | Page and native lifecycles, manual pauses and network returns            |
| `src/push.ts`, `src/hint.ts`, `src/push-worker.ts`           | Login hints, duplicate checks and forwarding from the service worker     |
| `src/store.ts`, `src/query.ts`                               | Borrowed snapshots and batched query refreshes                           |
| `src/schema.ts`                                              | Synchronous Standard Schema decoders and bounded field paths             |
| `src/worker.ts`, `src/remote.ts`, `src/remote-batch.ts`      | Dedicated worker connections and ordered delivery across a port          |
| `src/tabs.ts`, `src/tabs-upstream.ts`                        | Tab ownership, upstream joins and relay of raw input                     |
| `src/ordered.ts`, `src/position.ts`                          | Numbered event rules, epochs and links between changes                   |
| `src/recovery.ts`, `src/replay.ts`                           | Snapshots, page checks and live changes during recovery                  |
| `src/list.ts`, `src/trace.ts`, `src/decisions.ts`            | Channel numbers, retained decisions and their explanations               |
| `src/devtools.ts`, `src/panel-view.ts`, `src/panel-style.ts` | The read-only panel and TanStack Devtools plugin                         |
| `src/cli.ts`, `src/mcp.ts`                                   | The stream listener, report file and MCP server                          |
| `src/mcp-meta.ts`, `src/mcp-report.ts`                       | Request metadata, report checks and read-only tools                      |
| `src/server.ts`, `src/hub-wire.ts`, `src/hub-work.ts`        | The WebSocket hub, its frames and its bounded checks                     |
| `src/hub-history.ts`, `src/server-history.ts`                | History for each channel and the shared bounded log                      |
| `src/server-sse.ts`, `src/stream-history.ts`                 | The event stream and its history                                         |
| `src/stream-reader.ts`                                       | The bounded queue of each stream reader                                  |
| `src/intercept.ts`, `src/recording.ts`                       | Test wrappers and redaction before storage                               |
| `src/playback.ts`, `src/faults.ts`                           | Timed playback and repeatable faults                                     |
| `src/input.ts`, `src/local.ts`, `src/testing.ts`             | Local producers and the controllable test source                         |
| `src/fake-clock.ts`, `src/contract.ts`                       | The simulated clock and adapter checks                                   |
| `src/binding.ts`, `src/sampled.ts`                           | Shared observation and slower readers of a channel value                 |
| `src/react.ts`, `src/vue.ts`, `src/svelte.ts`                | Hooks, refs and stores for components                                    |
| `src/solid.ts`, `src/angular.ts`                             | Accessors and signals for components                                     |
| `tests/helper.ts`, `tests/wire.ts`, `tests/stream.ts`        | Test sessions, sockets and streaming responses                           |
| `tests/acceptance/`                                          | Outages, account switches and restarts with several live sources         |
| `tests/types.ts`, `scripts/consumer.ts`                      | Inference, rejected uses and checks against the packed package           |
| `docs/server.md`, `docs/ordered.md`, `docs/debugging.md`     | The server entry points, recovery rules and ways to inspect delivery     |
| `docs/protocols.md`                                          | Servers people already run, their logins, refusals and limits            |
| `docs/compatibility.md`                                      | What stays the same within 1.x and what CI runs on                       |
| `docs/api.md`, `scripts/api.ts`                              | Generated reference. Edit the comments in `src` and run `bun run docs`   |
| `examples/recipes/`, `docs/recipes.md`                       | Checked examples and their exact copies                                  |
| `examples/apps/`, `examples/moving/`, `docs/moving.md`       | Whole apps, programs before and after a move, and the guide to them      |
| `tests/history/`, `scripts/verify-history.ts`                | Programs written for each earlier release that must still work           |
| `scripts/verify-declarations.ts`, `scripts/declaration-*`    | Public types against the last release and the accepted differences       |
| `scripts/verify-apps.ts`, `scripts/verify-browser.ts`        | Example apps on the packed package and the browser scripts in `tests/`   |
| `tests/input/`                                               | Generated input for the parsers, protocols and options                   |
| `site/`, `scripts/site.ts`, `scripts/browser.ts`             | Demo, document pages and browser checks                                  |

## What must stay true

1. Each source owns its own state. Never let a failure stop a different source. An owned adapter reconnects through the core, including when hosted in a worker. A borrowed client keeps its own connection policy and stays open when detached.
2. Scope all work to the right session, attempt and join. Install cleanup before starting a link. After an `await`, check `attempt.live()` before acting. Keep the sink that belongs to that join. Retire old work before calling user cleanup. Nothing from a previous login can reach the next one.
3. A source, event and optional key identify a channel. Listeners for the same channel share one join. A tab owner shares an upstream join among interested tabs. Stops are safe to repeat. Watching only status never joins a channel or opens a connection. It registers a watcher, and a watched keyed channel can count against `maxKeys`. Creating a client, looking up a key and rendering on a server open nothing.
4. Connection phase, channel phase and freshness are separate. A new connection cannot make old data current. Only a rule with evidence of a complete value can do that. For `ordered`, only `dense` and `linked` can prove coverage from a snapshot or replay through all known changes. Mark a break before notifying observers. Count breaks, never guess how many messages were missed.
5. Read credentials on each attempt. Back off after failures. Respect the server's minimum wait even across pause and resubscription. Refuse permanently only on evidence. A planned reconnect does not add a failure.
6. Decode synchronously, once per input to each consuming channel. With worker decoding, that check runs away from the page. A shared tab source relays raw inputs for each consuming tab to check. Commit a value before calling listeners. Keep the same snapshot until a change. Do not copy listener arrays on delivery. A listener can add or remove listeners, send another event, throw or end the session. Test those cases.
7. Limit pending work by count, bytes and age. Report overflow and break coverage. Read time, set timers and draw random delays through the injected clock. Check elapsed wall time before delivery because timers can be late.
8. Keep ES modules, zero runtime dependencies and separate entry points. Each framework entry point imports only its own framework. Each framework is an optional peer. Imports between source files end in `.js`. Examples use public entry points. Public types are readonly, infer names and payloads and contain no `any`.

## Checks

Use Bun 1.5.0. Install with `bun install --frozen-lockfile`. Keep the minimum release age in `bunfig.toml`.

- `bun run verify typecheck test` checks types and runs tests. To narrow it further, run `bun test tests/session.test.ts` or another single file.
- `bun run verify` runs the local gates, including the package and the site. See [Contributing](CONTRIBUTING.md) for prerequisites and the additional CI browsers.
- `bun run format` formats the checkout. `bun run lint` runs the rules that need types, but only `bun run typecheck` reports type errors. `bun run docs` regenerates the reference.
- `bun run verify size` builds and measures the package. Check the table and badge in [the README](README.md#size) when bundles change. Run `bun run bench` separately for comparable timings.

## Conventions

- Add a failing test first. Use the simulated clock and network. Do not call an external server. Add positive and negative type cases for changes to inference.
- Give every public export a doc comment and a compiling `@example`. Explain each public property. Keep the recipes and their files identical. Check links and examples with `bun test tests/docs.test.ts`.
- Write short sentences. Use the name `eventradio`. Avoid slogans, long dashes and emojis. Use invented hosts, accounts and payloads.
- Keep changes small. Name commits `type(scope): lowercase summary`. Never publish or deploy to test a change. See [Releases](CONTRIBUTING.md#releases).
