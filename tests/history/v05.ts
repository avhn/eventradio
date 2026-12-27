import { createClient, latest, type Channel } from "eventradio";
import { local } from "eventradio/local";
import { useValue } from "eventradio/react";
import { createElement, version } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { same } from "./check.js";

const bus = local({ count: latest(Number) });
const live = createClient({ cart: bus.source });
const channel = live.events.cart.count;
function Counter({ count }: { count: Channel<number> | null }) {
  return createElement(
    "span",
    null,
    useValue(count, (n) => n?.toFixed() ?? (count ? "waiting" : "signed out")),
  );
}
try {
  same(renderToStaticMarkup(createElement(Counter, { count: channel })), "<span>waiting</span>");
  same(renderToStaticMarkup(createElement(Counter, { count: null })), "<span>signed out</span>");
  console.log(`React ${version}: rendered both account states.`);
} finally {
  live.end();
}
