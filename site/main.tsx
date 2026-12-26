import { createRoot, hydrateRoot } from "react-dom/client";
import { Demo } from "./demo.js";
import { session } from "./session.js";

if (window.frameElement?.id === "sharing-peer") {
  void import("./sharing.js").then(({ joinFrame }) => joinFrame());
} else {
  const root = document.getElementById("demo")!;
  const demo = <Demo initial={session("Ada")} />;
  if (root.hasChildNodes()) hydrateRoot(root, demo);
  else createRoot(root).render(demo);

  const sharing = document.querySelector<HTMLDetailsElement>("#sharing")!;
  function startSharing() {
    if (!sharing.open) return;
    sharing.removeEventListener("toggle", startSharing);
    void import("./sharing.js").then(({ mountSharing }) => mountSharing(sharing, import.meta.url));
  }
  sharing.addEventListener("toggle", startSharing);
  startSharing();
}
