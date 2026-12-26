import { keyed } from "eventradio";

// The server and the client import this one map.
export const events = { quote: keyed(Number) };
