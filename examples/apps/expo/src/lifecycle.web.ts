import { page } from "eventradio/resume";

/** In a browser, the page reports when it is hidden, shown, frozen or online again. */
export const lifecycle = page({ pauseAfterMs: 5000 });
