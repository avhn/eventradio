import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App.js";
import { createSessions } from "./sessions.js";
import "./styles.css";

// The condition is a constant in a production build, so the panel is left out of it.
const trace = import.meta.env.DEV ? (await import("./developer.js")).developer() : undefined;

const sessions = createSessions({ base: "", storage: localStorage });
const url = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/live`;

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App sessions={sessions} live={{ url, trace }} />
  </StrictMode>,
);
