import { asyncResult, decodeError, synchronous } from "./list.js";
import type { Decoder, Safe } from "./types.js";

type Success = {
  /** This is the output after validation and any transforms. */
  readonly value: unknown;
  /** A successful check has no issues. */
  readonly issues?: undefined;
};

type Segment = {
  /** Only the key identifies the field. */
  readonly key: PropertyKey;
};

type Issue = {
  /** The validator's own message can contain private data. */
  readonly message: string;
  /** The path starts at the root of the input. */
  readonly path?: readonly (PropertyKey | Segment)[] | undefined;
};

type Validation =
  | Success
  | {
      /** Each issue describes a failed check. */
      readonly issues: readonly Issue[];
    };

type StandardSchema<Result> = {
  /** The validator exposes its Standard Schema interface here. */
  readonly "~standard": {
    /** Only version 1 is supported. */
    readonly version: 1;
    /** This is the name of the validation library. */
    readonly vendor: string;
    /** Libraries can declare these types without providing them at runtime. */
    readonly types?:
      | {
          /** This is the input before validation. */
          readonly input: unknown;
          /** This is the value listeners receive. */
          readonly output: unknown;
        }
      | undefined;
    /** Check one input and return either the output or the issues. */
    readonly validate: (raw: unknown) => Result | Promise<Result>;
  };
};

// These agree for a Standard Schema. A handwritten validator may omit types or return only issues.
type SchemaOutput<S extends StandardSchema<unknown>> =
  | Extract<S["~standard"]["types"], { readonly output: unknown }>["output"]
  | Extract<Awaited<ReturnType<S["~standard"]["validate"]>>, Success>["value"];

function field(key: PropertyKey, first: boolean) {
  if (typeof key === "symbol") return "[symbol]";
  if (typeof key === "number") return Number.isSafeInteger(key) && key >= 0 && `[${key}]`;
  if (typeof key !== "string" || !/^[\w$.-]{0,64}$/.test(key)) return;
  if (!/^[A-Za-z_$][\w$]*$/.test(key)) return `["${key}"]`;
  return first ? key : `.${key}`;
}

function location(issue: Issue) {
  const { path } = issue;
  let text = "";
  for (let i = 0; path && i < path.length; i++) {
    const part = path[i]!;
    // Zod marks the issue, Valibot the segment. A rejected key is itself input.
    if (
      (i === path.length - 1 && "code" in issue && issue.code === "invalid_key") ||
      (typeof part === "object" && "origin" in part && part.origin === "key")
    )
      return text + "[field]";
    const name = field(typeof part === "object" ? part.key : part, !text);
    if (!name || text.length + name.length > 128) return text + "[field]";
    text += name;
  }
  return text;
}

/** Turn a synchronous Standard Schema v1 validator into a decoder. Listeners receive its output.
 * A problem omits raw field values and the validator's message. It shows a path when available
 * and may shorten it. Dictionary keys may appear when their values fail validation. Do not put
 * account IDs or other private data in custom issue paths.
 * Asynchronous validation is not supported.
 * @example
 * const count = schema({
 *   "~standard": {
 *     version: 1, vendor: "counter",
 *     validate: raw => typeof raw === "number" ? { value: raw } : { issues: [{ message: "Expected a number." }] },
 *   },
 * });
 * const events = { count: latest(count) };
 */
export function schema<S extends StandardSchema<Validation>>(
  definition: S,
): Decoder<Safe<SchemaOutput<S>>>;
export function schema(definition: StandardSchema<Validation>): Decoder<unknown> {
  const standard = definition?.["~standard"];
  if (
    standard?.version !== 1 ||
    typeof standard.vendor !== "string" ||
    typeof standard.validate !== "function"
  )
    throw new TypeError("Use a Standard Schema v1 validator.");
  return synchronous((raw) => {
    let hint = "The schema returned a promise. Use a synchronous schema.";
    try {
      const result = standard.validate(raw);
      if (!asyncResult(result)) {
        const { issues } = result;
        if (issues) {
          const path = issues[0] && location(issues[0]);
          hint = path ? `Check the input at ${path}.` : "Check the input against the schema.";
        } else {
          const value = result.value;
          if (!asyncResult(value)) return value;
        }
      }
    } catch {
      // A thrown exception can contain the input too, even in its stack or cause.
      hint = "The schema threw an error. Check its validation code.";
    }
    throw decodeError(hint);
  });
}
