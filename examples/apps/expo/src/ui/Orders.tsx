import { useStatus, useValue } from "eventradio/react";
import { FlatList, Text, View } from "react-native";
import type { Session } from "../session";
import { useTheme } from "./theme";

export function Orders({ session }: { readonly session: Session }) {
  const theme = useTheme();
  const snapshot = useValue(session.orders);
  const { freshness } = useStatus(session.orders.status);
  const stale = !!snapshot && freshness !== "current";
  return (
    <FlatList
      data={snapshot?.state ?? []}
      keyExtractor={(order) => order.id}
      contentContainerStyle={{ padding: 12, gap: 8 }}
      ListHeaderComponent={
        stale ? (
          <Text style={{ color: theme.warn }}>These orders may be out of date.</Text>
        ) : undefined
      }
      ListEmptyComponent={
        <Text style={{ color: theme.quiet }}>
          {snapshot ? "No orders yet. Choose a company under Prices." : "Loading orders"}
        </Text>
      }
      renderItem={({ item }) => {
        const done = item.filled >= item.quantity;
        return (
          <View style={{ padding: 12, borderRadius: 8, backgroundColor: theme.card, gap: 4 }}>
            <Text style={{ color: theme.text, fontWeight: "700" }}>
              {item.side === "buy" ? "Buy" : "Sell"} {item.quantity} {item.symbol}
            </Text>
            <Text style={{ color: done ? theme.up : theme.quiet }}>
              {done ? "Filled" : `${item.filled} of ${item.quantity} filled`}
            </Text>
          </View>
        );
      }}
    />
  );
}
