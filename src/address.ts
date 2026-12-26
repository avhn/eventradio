/** Resolve an address such as `/live` against the page or the worker script.
 * @example
 * const url = address("/live")?.href;
 */
export function address(input: string) {
  try {
    return new URL(input, globalThis.document?.baseURI ?? globalThis.location?.href);
  } catch {
    // An address can hold credentials. Never put it in a problem.
  }
}

export const unresolved = "Without a page, use an absolute address.";

/** Resolve the address of a socket and turn http into ws.
 * @example
 * const url = socketAddress("/live"); // wss://example.org/live
 */
export function socketAddress(input: string) {
  return address(input)?.href.replace(/^http/, "ws");
}
