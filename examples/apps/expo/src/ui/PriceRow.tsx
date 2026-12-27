import { useStatus, useValue } from "eventradio/react";
import { memo } from "react";
import { Pressable, Text, View } from "react-native";
import { money } from "../copy";
import type { Session } from "../session";
import type { Instrument } from "../wire";
import type { Pressed } from "./parts";
import { useTheme } from "./theme";

export const rowHeight = 64;

const whole = (price: number | undefined) => price;

/** A row asks for its price only while the list keeps it mounted. */
export const PriceRow = memo(function PriceRow(props: {
  readonly session: Session;
  readonly item: Instrument;
  readonly watched: boolean;
  readonly open: (symbol: string) => void;
}) {
  const { session, item, watched } = props;
  const theme = useTheme();
  const quote = session.live.events.market.quote(item.symbol);
  const price = useValue(quote, whole, { everyMs: 500 });
  const { freshness } = useStatus(quote.status);
  const current = freshness === "current";
  const change = price === undefined ? 0 : price - item.price;
  const color = !current ? theme.quiet : change < 0 ? theme.down : theme.up;
  const focus = (focused: boolean | undefined) => ({
    borderWidth: 2,
    borderRadius: 6,
    borderColor: focused ? theme.focus : "transparent",
  });
  return (
    <View
      style={{
        height: rowHeight,
        flexDirection: "row",
        alignItems: "center",
        borderBottomWidth: 1,
        borderColor: theme.line,
        paddingHorizontal: 8,
      }}
    >
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={`${item.name}, ${item.symbol}, ${money(price ?? item.price)}${
          current ? "" : ", last known"
        }. Order`}
        onPress={() => props.open(item.symbol)}
        style={({ focused }: Pressed) => ({
          flex: 1,
          minHeight: 52,
          flexDirection: "row",
          alignItems: "center",
          gap: 8,
          paddingHorizontal: 4,
          ...focus(focused),
        })}
      >
        <View style={{ flex: 1, minWidth: 0 }}>
          <Text numberOfLines={1} style={{ color: theme.text, fontWeight: "700" }}>
            {item.symbol}
          </Text>
          <Text numberOfLines={1} style={{ color: theme.quiet }}>
            {item.name}
          </Text>
        </View>
        <View style={{ alignItems: "flex-end" }}>
          <Text
            style={{
              color: current ? theme.text : theme.quiet,
              fontVariant: ["tabular-nums"],
              fontSize: 16,
            }}
          >
            {money(price ?? item.price)}
          </Text>
          <Text style={{ color, fontVariant: ["tabular-nums"], fontSize: 12 }}>
            {current ? `${change < 0 ? "" : "+"}${money(change)}` : "last known"}
          </Text>
        </View>
      </Pressable>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={`${watched ? "Stop watching" : "Watch"} ${item.symbol}`}
        aria-pressed={watched}
        onPress={() => void session.toggle(item.symbol)}
        style={({ focused }: Pressed) => ({
          width: 48,
          height: 48,
          alignItems: "center",
          justifyContent: "center",
          ...focus(focused),
        })}
      >
        <Text style={{ fontSize: 22, color: watched ? theme.accent : theme.quiet }}>
          {watched ? "\u2605" : "\u2606"}
        </Text>
      </Pressable>
    </View>
  );
});
