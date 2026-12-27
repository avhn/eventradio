// The Bun unit test supplies server HTML on stdin. The browser gate renders its own fixture.
if (Bun.argv.includes("--chrome")) {
  const { inChrome } = await import("./angular-chrome.js");
  await inChrome();
} else {
  const { hydrate } = await import("./angular-hydrate.js");
  await hydrate(await Bun.stdin.text(), Bun.argv.includes("--zoned"));
}

export {};
