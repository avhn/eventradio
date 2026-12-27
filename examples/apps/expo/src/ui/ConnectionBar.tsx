import { useStatus } from "eventradio/react";
import { useEffect, useState } from "react";
import { Text, View } from "react-native";
import { connectionText } from "../copy";
import type { Session } from "../session";
import { useTheme } from "./theme";

export function ConnectionBar({ session }: { readonly session: Session }) {
  const theme = useTheme();
  const connection = useStatus(session.live.status.market);
  const [now, setNow] = useState(Date.now);
  const counting = connection.phase === "waiting";
  useEffect(() => {
    if (!counting) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [counting]);
  const { tone, text } = connectionText(connection, now);
  const color = tone === "ok" ? theme.up : tone === "warn" ? theme.warn : theme.quiet;
  return (
    <View role="status" accessibilityLiveRegion="polite">
      <View style={{ flexDirection: "row", gap: 8, alignItems: "center" }}>
        <View style={{ width: 10, height: 10, borderRadius: 5, backgroundColor: color }} />
        <Text style={{ color, flexShrink: 1 }}>{text}</Text>
      </View>
    </View>
  );
}
