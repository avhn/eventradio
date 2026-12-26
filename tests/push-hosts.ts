// Run `bun tests/push-hosts.ts` after a build. Keep the native toolchain out of normal installs.
import { $ } from "bun";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const root = join(import.meta.dir, "..");
const app = await mkdtemp(join(tmpdir(), "eventradio-hosts-"));
const mobile = `
  import { AppState } from "react-native";
  import { addNotificationReceivedListener } from "expo-notifications";
  import { getMessaging, onMessage } from "@react-native-firebase/messaging";
  import { createClient } from "eventradio";
  import { native } from "eventradio/resume";
  import { push } from "eventradio/push";

  const login = { audience: "login_7" };
  const expo = push(receive => {
    const listener = addNotificationReceivedListener(event => receive(event.request.content.data));
    return () => listener.remove();
  }, login);
  const firebase = push(receive => onMessage(getMessaging(), event => receive(event.data)), login);
  declare function onOnline(wake: () => void): () => void;
  const lifecycle = native(AppState, { onOnline, pauseAfterMs: 15000 });
  const phone = createClient({ expo, firebase }, { lifecycle });
  // @ts-expect-error A network listener must return its cleanup.
  native(AppState, { onOnline: () => {} });
  phone.events.expo.hint.on(({ id }) => id.toUpperCase());
  // @ts-expect-error A push has no position.
  phone.events.firebase.hint.on(hint => hint.cursor);
  // @ts-expect-error The producer cannot deliver its own event type.
  phone.events.firebase.deposit.on(() => {});
`;
const worker = `
  import { handlePush, forwardPush } from "eventradio/push/worker";
  declare const scope: ServiceWorkerGlobalScope;
  scope.addEventListener("push", event => {
    handlePush(event, async (hint, needsNotification) => {
      if (needsNotification) await scope.registration.showNotification("New activity");
      if (hint) await forwardPush(scope.clients, hint);
    });
  });
`;

async function check(file: string, code: string, lib: string[]) {
  await Bun.write(join(app, file), code);
  await Bun.write(
    join(app, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        module: "ESNext",
        moduleResolution: "Bundler",
        lib,
        types: [],
        strict: true,
        exactOptionalPropertyTypes: true,
        noEmit: true,
        skipLibCheck: file === "mobile.ts",
      },
      files: [file],
    }),
  );
  await $`bun check --no-script`.cwd(app);
}

try {
  await Bun.write(
    join(app, "package.json"),
    JSON.stringify({
      private: true,
      type: "module",
      devDependencies: {
        "react-native": "0.89.0",
        "expo-notifications": "59.0.0",
        "@react-native-firebase/messaging": "27.2.0",
      },
    }),
  );
  await cp(join(root, "bunfig.toml"), join(app, "bunfig.toml"));
  await $`bun install --ignore-scripts`.cwd(app);
  const library = join(app, "node_modules/eventradio");
  await cp(join(root, "dist"), join(library, "dist"), { recursive: true });
  await cp(join(root, "package.json"), join(library, "package.json"));
  await check("mobile.ts", mobile, ["ES2022"]);
  await check("worker.ts", worker, ["ES2022", "WebWorker"]);
} finally {
  await rm(app, { recursive: true });
}
