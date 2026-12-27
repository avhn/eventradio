// What the server and the page agree on.

export interface Account {
  readonly id: string;
  readonly name: string;
  readonly depot: string;
}

export interface Login {
  // Changes with every sign-in, so late work of an earlier one can be recognised.
  readonly id: string;
  readonly account: Account;
  readonly access: string;
  readonly refresh: string;
}

export const stages = ["new", "packing", "ready", "sent"] as const;

export interface Order {
  readonly id: string;
  readonly customer: string;
  readonly items: number;
  readonly stage: (typeof stages)[number];
  readonly rush: boolean;
}

// Rush handling is paid from the courier budget of the depot.
export const rushCents = 1200;
