import { useValue } from "eventradio/react";
import { useEffect, useRef } from "react";
import type { Account } from "../shared/model.js";
import { Budget } from "./Budget.js";
import { Connection } from "./Connection.js";
import { DemoControls } from "./DemoControls.js";
import type { Live } from "./live.js";
import { Orders } from "./Orders.js";
import type { Grant } from "./sessions.js";

export function Board({
  account,
  live,
  grant,
  onSwitch,
  onSignOut,
}: {
  account: Account;
  live: Live;
  grant: Grant;
  onSwitch: () => void;
  onSignOut: () => void;
}) {
  const title = useRef<HTMLHeadingElement>(null);
  useEffect(() => title.current?.focus(), []);
  const { depot } = account;
  const rush = useValue(live.events.board.rush(depot));
  return (
    <>
      <header>
        <div>
          <h1 ref={title} tabIndex={-1}>
            Depot board
          </h1>
          <p>
            {account.name}, {depot} depot
          </p>
        </div>
        <nav aria-label="Account">
          <button type="button" onClick={onSwitch}>
            Switch user
          </button>
          <button type="button" onClick={onSignOut}>
            Sign out
          </button>
        </nav>
      </header>
      <main>
        <Connection live={live} depot={depot} />
        <Budget channel={live.events.board.budget(depot)} />
        <Orders live={live} grant={grant} depot={depot} rush={rush?.state.on ?? false} />
        <DemoControls grant={grant} live={live} />
      </main>
    </>
  );
}
