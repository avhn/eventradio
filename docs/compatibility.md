# Compatibility

Starting with 1.0.0, eventradio follows [semantic versioning](https://semver.org/). You should be able to upgrade within 1.x without rewriting code that uses the [public entry points](api.md) and their documented behavior. This includes programs written against earlier releases. It does not cover imports from `dist` or an undocumented property you found on an object.

## What needs a major version

- Removing or renaming an entry point, export, option, built-in event, phase, freshness or problem code.
- Rejecting an input the public types allowed, requiring a new field or adding a case to a result that callers can exhaustively check. For example, a new connection phase would break an exhaustive `switch`.
- Changing a default in a way that breaks a working app, such as lowering a queue limit. Changing what `current` proves, when the client clears a value or what survives `end()`.
- Breaking the [hub or event stream protocol](server.md). This includes the meaning of existing frames, close codes, resume ids and headers. A client and server using those features need not upgrade together.
- Removing a [command, option or exit code](debugging.md#listen-in-a-terminal), changing its meaning or dropping support for version 1 trace reports.
- Dropping a supported runtime or narrowing the framework peer ranges below. A version used to run a test is not itself a minimum requirement.

## What can change in 1.x

A minor release can add exports, optional fields and options, or accept more inputs. It can deprecate a name without removing it. It may raise the minimum TypeScript version once that version is at least two years old. Check the [changelog](../CHANGELOG.md) before upgrading a project pinned to an old compiler.

A patch can fix a bug where behavior contradicts the documentation. Use a problem's `code`, not its message. Message wording, the developer panel, bundle sizes, speed and the exact retry delay within the documented range can change.

The messages between tabs or between a page and a worker are internal. Deploy the page and its worker from the same build. During a rollout, tabs on different versions may open separate connections. Use a different sharing name if the events or their meaning change. Do not construct or inspect fields starting with `eventradio.v1.`. They connect the package's entry points.

## Deprecated names

Deprecated names keep working throughout 1.x. The declarations mark them with `@deprecated` and name a replacement. If you pass both names below, `heartbeatMs` wins.

| Deprecated in 0.9.0                                                                  | Use instead   |
| ------------------------------------------------------------------------------------ | ------------- |
| [Phoenix](protocols.md#phoenix-channels-and-supabase-realtime) `heartbeatIntervalMs` | `heartbeatMs` |
| [SignalR](protocols.md#aspnet-core-signalr) `keepAliveMs`                            | `heartbeatMs` |

## Platforms and checks

The [CI workflow](https://github.com/avhn/eventradio/blob/main/.github/workflows/ci.yml) runs on pull requests and pushes to `main`. The release workflow calls it too. The table distinguishes those checks from optional local tests. It does not imply that every combination of versions has run.

| Platform                            | What runs and when                                                                                                                                                                                                                                                    |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Bun 1.5.0 on Linux                  | In each CI job for Node.js, Bun runs type checks, tests, builds, package checks, example apps and the site.                                                                                                                                                           |
| Node.js 22, 24 and 26 on Linux      | Each CI run tests the packed package, earlier programs, framework imports and [local WebSocket and HTTP connections](https://github.com/avhn/eventradio/blob/main/tests/node.mjs).                                                                                    |
| Google Chrome                       | Each Node.js job checks the demo, keyboard navigation, layout, themes and links. The Node.js 24 job also runs [browser scripts](https://github.com/avhn/eventradio/blob/main/scripts/verify-browser.ts) for Angular, devtools, push, event streams, tabs and workers. |
| Firefox and WebKit                  | Each CI run checks [the site](https://github.com/avhn/eventradio/blob/main/scripts/browser.ts) with Playwright's engines. This is not the full Chrome suite or Safari on a device.                                                                                    |
| Deno                                | When installed, Deno runs earlier programs and a [local WebSocket upgrade and join](https://github.com/avhn/eventradio/blob/main/tests/hub-adapters.test.ts).                                                                                                         |
| Cloudflare `workerd`                | The history check runs earlier programs when installed. The [server recipes](server.md) have also run in separate local trials, including waking a Durable Object. Not tested on Cloudflare's network.                                                                |
| Expo 58.1.2 and React Native 0.88.2 | CI checks types and tests [the app](https://github.com/avhn/eventradio/blob/main/examples/apps/expo/README.md) against a local server. Web tests and iOS and Android bundles are separate checks. No phone or simulator test.                                         |
| TypeScript 5.4.5 and 7.0.2          | Both compile earlier programs with strict settings in CI. The [consumer check](https://github.com/avhn/eventradio/blob/main/scripts/consumer.ts) also uses 5.4.5 for the package and React 18, not the other framework bindings.                                      |

Use an ES module environment with ES2022 features and the APIs your source needs. For example, polling and tab sharing use `Object.hasOwn`. [MDN's compatibility data](https://github.com/mdn/browser-compat-data/blob/main/javascript/builtins/Object.json) lists Chrome 93, Firefox 92 and Safari 15.4 for that method alone. Those are not tested browser minimums. The browser jobs use current engines, not old versions. For [React Native streams](recipes.md#react-native), pass a streaming `fetch` explicitly.

## Frameworks

Install only the peer for the [binding](recipes.md#framework-bindings) you use. The package accepts the ranges on the left. The checks exercise specific versions, not every version in each range.

| Peer and range                  | Checked in CI                                                                                                                                                                                                    |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `react` `>=18`                  | 18.3.1 and 19.3.1 render [the same component on the server](https://github.com/avhn/eventradio/blob/main/tests/history/v05.ts). The consumer runs component tests on 18.3.1. The main suite and demo use 19.3.1. |
| `vue` `^3.3.0`                  | 3.5.47, including the inbox component and its subscriptions.                                                                                                                                                     |
| `svelte` `^4.0.0 \|\| ^5.60.2`  | 4.0.0 and 5.60.2, including compiled components and store updates.                                                                                                                                               |
| `solid-js` `^1.0.0 \|\| ^2.0.0` | 1.0.0, 1.9.21 and 2.0.5, including changing channels and disposing readers.                                                                                                                                      |
| `@angular/core` `>=17`          | 22.3.3, including server rendering and hydration in Chrome.                                                                                                                                                      |

## How upgrades are checked

The [history check](https://github.com/avhn/eventradio/blob/main/scripts/verify-history.ts) installs the new package from a tarball, compiles programs written for earlier releases and runs them. The [declaration check](https://github.com/avhn/eventradio/blob/main/scripts/verify-declarations.ts) compares public types with the previous release. A flagged difference needs a written reason. Neither check can verify your server's guarantees or every use of TypeScript inference. Run your own type checks and tests when upgrading.
