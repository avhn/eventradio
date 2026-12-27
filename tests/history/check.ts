/** Compare the result of a historical program without using a test framework.
 * @example
 * same(2 + 2, 4);
 */
export function same(actual: unknown, expected: unknown) {
  if (!Object.is(actual, expected)) {
    throw new Error(`Expected ${String(expected)} but received ${String(actual)}.`);
  }
}
