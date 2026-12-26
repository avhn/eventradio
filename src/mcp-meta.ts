import { object } from "./mcp-report.js";

/** Requests and progress tokens use the same string or integer identifiers.
 * @example
 * const valid = validId(0);
 */
export function validId(value: unknown): value is string | number {
  return typeof value === "string" || Number.isSafeInteger(value);
}

function text(value: unknown) {
  return typeof value === "string";
}

function optional(value: unknown, check: (field: unknown) => boolean) {
  return value === undefined || check(value);
}

function flag(value: unknown) {
  return typeof value === "boolean";
}

function icon(value: unknown) {
  return (
    object(value) &&
    text(value.src) &&
    optional(value.mimeType, text) &&
    (value.theme === undefined || value.theme === "light" || value.theme === "dark") &&
    (value.sizes === undefined || (Array.isArray(value.sizes) && value.sizes.every(text)))
  );
}

function client(value: unknown) {
  return (
    object(value) &&
    text(value.name) &&
    text(value.version) &&
    optional(value.title, text) &&
    optional(value.description, text) &&
    optional(value.websiteUrl, text) &&
    (value.icons === undefined || (Array.isArray(value.icons) && value.icons.every(icon)))
  );
}

function extensions(value: unknown) {
  return object(value) && Object.values(value).every(object);
}

function roots(value: unknown) {
  return object(value) && optional(value.listChanged, flag);
}

function sampling(value: unknown) {
  return object(value) && optional(value.context, object) && optional(value.tools, object);
}

function form(value: unknown) {
  return object(value) && optional(value.applyDefaults, flag);
}

function elicitation(value: unknown) {
  return object(value) && optional(value.url, object) && optional(value.form, form);
}

function capabilities(value: unknown) {
  return (
    object(value) &&
    optional(value.roots, roots) &&
    optional(value.sampling, sampling) &&
    optional(value.elicitation, elicitation) &&
    optional(value.experimental, extensions) &&
    optional(value.extensions, extensions)
  );
}

/** Return the requested revision only for valid reserved fields. Leave extensions alone.
 * @example
 * const version = protocolVersion({
 *   "io.modelcontextprotocol/protocolVersion": "2026-07-28",
 *   "io.modelcontextprotocol/clientCapabilities": {},
 * });
 */
export function protocolVersion(meta: unknown) {
  if (!object(meta)) return;
  const version = meta["io.modelcontextprotocol/protocolVersion"];
  const info = meta["io.modelcontextprotocol/clientInfo"];
  const log = meta["io.modelcontextprotocol/logLevel"];
  if (
    text(version) &&
    capabilities(meta["io.modelcontextprotocol/clientCapabilities"]) &&
    optional(info, client) &&
    optional(meta.progressToken, validId) &&
    (log === undefined ||
      (text(log) && /^(debug|info|notice|warning|error|critical|alert|emergency)$/.test(log)))
  )
    return version;
}
