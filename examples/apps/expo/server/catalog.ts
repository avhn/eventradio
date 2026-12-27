import type { Instrument } from "../src/wire";

const first = [
  ["AL", "Alder"],
  ["BR", "Brook"],
  ["CE", "Cedar"],
  ["DU", "Dune"],
  ["EL", "Elm"],
  ["FJ", "Fjord"],
  ["GA", "Garnet"],
  ["HA", "Harbor"],
  ["IV", "Ivory"],
  ["JU", "Juniper"],
  ["KE", "Kestrel"],
  ["LA", "Lantern"],
  ["MA", "Maple"],
  ["NO", "Nova"],
  ["OR", "Orchard"],
  ["PI", "Pine"],
  ["QU", "Quarry"],
  ["RI", "Ridge"],
  ["SA", "Saffron"],
  ["TI", "Tide"],
  ["UM", "Umber"],
  ["VA", "Vale"],
  ["WI", "Willow"],
  ["ZE", "Zephyr"],
] as const;

const second = [
  ["FD", "Foods"],
  ["LG", "Logistics"],
  ["PW", "Power"],
  ["TX", "Textiles"],
  ["MD", "Medical"],
  ["RL", "Rail"],
  ["SW", "Software"],
  ["WT", "Water"],
  ["MN", "Mining"],
  ["OP", "Optics"],
  ["AG", "Farming"],
  ["SH", "Shipping"],
  ["BK", "Banking"],
  ["CH", "Chemicals"],
  ["HM", "Homes"],
  ["AV", "Aviation"],
  ["PR", "Press"],
  ["TL", "Telecom"],
  ["GL", "Glass"],
  ["TM", "Timber"],
] as const;

/** Invented companies, 480 of them. */
export const catalog: readonly Instrument[] = first.flatMap(([code, name], row) =>
  second.map(([tail, trade], column) => ({
    symbol: code + tail,
    name: `${name} ${trade}`,
    price: 12 + ((row * 37 + column * 53) % 240) + column / 20,
  })),
);
