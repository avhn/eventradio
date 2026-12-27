const day = 86400000;

/** Read a trimmed Retry-After header in milliseconds, up to 24 hours.
 * @example
 * const wait = retryAfter("120", 0);
 */
export function retryAfter(value: string, now: number) {
  if (/^\d+$/.test(value)) return Math.min(day, Number(value) * 1000);
  // Convert both obsolete HTTP date forms to GMT before parsing. Date.parse alone also
  // accepts numbers such as "1.5" and interprets dates without a zone in local time.
  const old = /^(\w{3})\w+, (\d\d)-(\w{3})-(\d\d) (\d\d:\d\d:\d\d GMT)$/.exec(value);
  if (old) {
    const latest = new Date(now).getUTCFullYear() + 50;
    const year = latest - ((latest - Number(old[4])) % 100);
    value = `${old[1]}, ${old[2]} ${old[3]} ${year} ${old[5]}`;
  } else {
    const ascii = /^(\w{3}) (\w{3}) ([ \d]\d) (\d\d:\d\d:\d\d) (\d{4})$/.exec(value);
    if (ascii)
      value = `${ascii[1]}, ${ascii[3]!.trim().padStart(2, "0")} ${ascii[2]} ${ascii[5]} ${ascii[4]} GMT`;
  }
  const time = Date.parse(value);
  if (!(time > now) || new Date(time).toUTCString() !== value) return 0;
  // A clock can count parts of a millisecond. Round up, never retry early.
  return Math.min(day, Math.ceil(time - now));
}
