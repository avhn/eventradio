# Contributing

Use [Bun](https://bun.com/) 1.5.0, Node.js 22 or newer and Google Chrome. Run `bun install --frozen-lockfile`, then `bun run verify`. You do not need a server account.

## Checks

`verify` runs the type checker, lint, formatting checks, tests with coverage, the package build, package checks, bundle sizes, a consumer of the packed package, programs written for each earlier release, the public types against the last release, the example apps, Node.js tests, the site build, benchmarks and the demo in Chrome. The consumer, history, declaration and app checks install packages in temporary folders. The declaration check needs the previous release in your Git history. The history check also runs on Deno and `workerd` when installed and prints which hosts it skips. The [CI workflow](.github/workflows/ci.yml) also runs the browser scripts in Chrome and checks the site in Firefox and WebKit. See [compatibility](docs/compatibility.md) for the full matrix and the rules for public changes.

| While working on         | Run                                                                                                               |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| A single behavior        | `bun test tests/session.test.ts` or the file for that behavior                                                    |
| Recovery or tracing      | `bun test tests/acceptance` to check outages, restarts and account switches with and without tracing              |
| Types and tests          | `bun run verify typecheck test`                                                                                   |
| Lint and formatting      | `bun run lint` and `bun run format`                                                                               |
| An export or doc comment | `bun run docs` and `bun test tests/docs.test.ts`                                                                  |
| Bundle size              | `bun run verify size` to build first, or `bun run size` after a build                                             |
| Delivery speed           | `bun run bench` on a quiet machine. See [benchmarks](docs/benchmarks.md)                                          |
| The demo                 | `bun run site:dev` while editing, then `bun run verify browser`                                                   |
| Tabs, push or devtools   | `bun run test:browser` to run each `tests/*-browser.ts` in Chrome                                                 |
| A long run               | `bun run soak --faults 1000000` to repeat sources and tabs through random failures                                |
| An example app           | `bun run verify apps`, or `bun install` and `bun run test` in its folder to use the released package              |
| The other browsers       | After the site build, `bun run site:test --firefox` and `bun run site:test --webkit` with those engines installed |

## What a change needs

- Show the behavior with a test that fails without the change. Use the clock and transports in `tests` to control time, input and failures. Keep network tests on this machine.
- For a public type, check both what an app can write and what the compiler must refuse. Keep runtime dependencies at zero. Explain why a new development dependency is needed.
- For a public export, add a doc comment and a complete `@example`. Edit the source instead of [the generated reference](docs/api.md). Change the [recipes](docs/recipes.md) and their source files together.
- For a new entry point, add its export to `package.json`, a budget to `scripts/size.ts` and a row to the [size table](README.md#size). Check the packed import in `scripts/consumer.ts`.
- For a change to a public type, `bun run verify declarations` lists what differs from the last release. Code that compiled before must still compile. Add a reason to `scripts/declaration-policy.mjs` if the difference is safe.
- For a new adapter, run [the contract checks](docs/api.md#checkadapter) against a controllable peer. See [the fixtures](tests/contract.test.ts) for owned and borrowed connections.
- Read [the repository rules](AGENTS.md) and [the architecture](docs/architecture.md) before changing subscriptions, retry rules or delivery. Report security issues [privately](SECURITY.md).

Use `type(scope): lowercase summary` for commits. In a pull request, describe what a developer could observe before and after the change and how you checked it.

## Releases

1. Set the version in `package.json`. Add the matching `## X.Y.Z` section to [CHANGELOG.md](CHANGELOG.md). Write it for someone upgrading an app. Run `bun run verify` and commit the version and notes together.
2. Before publishing, check [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/). The publisher must match `avhn/eventradio`, the workflow filename `release.yml` and the GitHub environment `npm`. If npm rejects the workflow identity, check these settings and whether the publisher entry is still valid.
3. A maintainer tags that commit `vX.Y.Z` and pushes the tag. A tag matching `v*.*.*` starts the [release workflow](.github/workflows/release.yml). It runs CI, checks that the tag matches the package version and requires a nonempty changelog section.
4. The workflow builds the package and publishes a new version to npm with provenance, a record of the build that produced it. It copies the changelog section into the GitHub release. A rerun skips an existing package version and an existing release. Check both before retrying a failed job.
5. After publishing, set the new version in each example app and in `examples/moving` with `bun add --exact eventradio@X.Y.Z` in each folder. In `scripts/verify-declarations.ts`, set `baseline` to the release commit and empty the list in `scripts/declaration-policy.mjs`. Add a program for the release to `tests/history` and register it in `versions` in `scripts/verify-history.ts`. Run `bun run verify history` to check that it runs against the packed package.

The [Pages workflow](.github/workflows/pages.yml) builds and tests the site separately on pushes to `main`.
