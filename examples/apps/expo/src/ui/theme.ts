import { useColorScheme } from "react-native";

const light = {
  page: "#f5f6f4",
  card: "#ffffff",
  line: "#dde1dc",
  text: "#17201b",
  quiet: "#56625b",
  accent: "#1f5c4a",
  onAccent: "#ffffff",
  up: "#1c6b43",
  down: "#a03b32",
  warn: "#8a5a00",
  focus: "#2563eb",
};

export type Theme = typeof light;

const dark: Theme = {
  page: "#101412",
  card: "#181e1b",
  line: "#2c3631",
  text: "#e8ede9",
  quiet: "#a3b0a8",
  accent: "#7cc4ac",
  onAccent: "#0b1a14",
  up: "#7fce9d",
  down: "#f09a90",
  warn: "#e8b45a",
  focus: "#8ab4ff",
};

export function useTheme(): Theme {
  return useColorScheme() === "dark" ? dark : light;
}
