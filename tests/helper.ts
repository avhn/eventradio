import {
  createClient,
  source,
  type Attempt,
  type Link,
  type Policy,
  type Problem,
} from "eventradio";
import { fakeClock } from "eventradio/testing";

export function setup() {
  const errors: Problem[] = [];
  const clock = fakeClock();
  return {
    clock,
    errors,
    onError: (problem: Problem) => {
      errors.push(problem);
    },
  };
}

export function owned(make: (a: Attempt) => Link, policy: Policy = {}) {
  const options = setup();
  const attempts: Attempt[] = [];
  const wire = source(
    {
      owner: "owned",
      create: () => (attempt) => {
        attempts.push(attempt);
        return make(attempt);
      },
    },
    { value: Number },
    policy,
  );
  const live = createClient({ wire }, options);
  const channel = live.events.wire.value;
  const stop = channel.on(() => {});
  return { ...options, attempts, live, channel, stop, status: live.status.wire.getSnapshot };
}
