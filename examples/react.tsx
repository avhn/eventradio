"use client";
import { createClient, keyed, latest } from "eventradio";
import { useEvent, useStatus, useValue } from "eventradio/react";
import { webSocket } from "eventradio/websocket";

function celsius(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("weather.temperature: Send a finite number in degrees Celsius.");
  return raw;
}

// The server sends {"event":"temperature","key":"harbor","data":18.4}.
const live = createClient({
  weather: webSocket("wss://weather.example/live", { temperature: keyed(latest(celsius)) }),
});

/** Log every reading. Show the last one at most every 200 milliseconds, next to the state of the feed.
 * @example
 * const view = <Temperature station="harbor" />;
 */
export function Temperature({
  station,
}: {
  /** Use the station name from the server. */
  readonly station: string;
}) {
  const readings = live.events.weather.temperature(station);
  useEvent(readings, (degrees) => console.log(station, degrees));
  const value = useValue(readings, (degrees) => degrees?.toFixed(1), { everyMs: 200 });
  const { freshness } = useStatus(readings.status);
  return (
    <p>
      {station}: {value ? `last reading ${value} °C` : "no reading yet"}, feed {freshness}
    </p>
  );
}
