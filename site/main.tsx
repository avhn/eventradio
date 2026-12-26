import { createRoot, hydrateRoot } from "react-dom/client";
import { Demo } from "./demo.js";

const root = document.getElementById("demo")!;
if (root.hasChildNodes()) hydrateRoot(root, <Demo />);
else createRoot(root).render(<Demo />);
