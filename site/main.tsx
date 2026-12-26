import { createRoot, hydrateRoot } from "react-dom/client";
import { Demo } from "./demo.js";
import { session } from "./session.js";

const root = document.getElementById("demo")!;
const demo = <Demo initial={session("Ada")} />;
if (root.hasChildNodes()) hydrateRoot(root, demo);
else createRoot(root).render(demo);
