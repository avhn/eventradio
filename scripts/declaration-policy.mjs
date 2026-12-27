// List only individually reviewed changes. The checksum binds each exception to its exact edit.
const sameRequest = "The new named request has the same readonly signal and refresh fields.";
const partialLimits = "Callers can leave out limits. The defaults fill in the others.";

/** Explain intentional changes to the declarations of the last release.
 * @example
 * Object.keys(accepted);
 */
export const accepted = {
  "dist/graphql.d.ts: GraphQLOptions changed (4ee1ae58b27f9949)": sameRequest,
  "dist/local.d.ts: local changed (33bf1ef64afe0b1a)": partialLimits,
  "dist/ordered.d.ts: Order changed (353b66d725d18868)": partialLimits,
  "dist/push.d.ts: push changed (f10aa6f432b4e754)": partialLimits,
  "dist/server.d.ts: HubOptions changed (56cb27a809fe7230)":
    "Pending work can also be limited for each user. Leaving it out changes nothing.",
  "dist/signalr.d.ts: SignalROptions changed (0230457242bc29d2)": sameRequest,
  "dist/socket-io.d.ts: socketIO changed (2b145d1d1eb493db)": sameRequest,
  "dist/sse.d.ts: sse changed (4ecaa65f91ea5976)": sameRequest,
  "dist/sse.d.ts: StreamFetch changed (e2a44c0e006210de)":
    "The response can also tell whether it was redirected. Every part added is optional.",
  "dist/types.d.ts: Policy changed (7dc14cf4ccd1a601)": partialLimits,
  "dist/websocket.d.ts: webSocket changed (ab6799e1cc3afaab)": sameRequest,
  "dist/worker.d.ts: WorkerOptions changed (14bedc69ca013622)": sameRequest,
};
