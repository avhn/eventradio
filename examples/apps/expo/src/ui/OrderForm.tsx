import { useEffect, useRef, useState } from "react";
import { Platform, Text, View } from "react-native";
import type { Session } from "../session";
import type { Side } from "../wire";
import { Button, Field, Notice } from "./parts";
import { useTheme } from "./theme";

const reference = () => `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;

export function OrderForm(props: {
  readonly session: Session;
  readonly symbol: string;
  readonly close: () => void;
}) {
  const { session, symbol, close } = props;
  const theme = useTheme();
  const [quantity, setQuantity] = useState("10");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState("");
  // One reference per intended order. A retry of the same order keeps it.
  const intent = useRef({ what: "", ref: "" });

  useEffect(() => {
    if (Platform.OS !== "web") return;
    const escape = (event: KeyboardEvent) => event.key === "Escape" && close();
    // React Native for Web stops key events from a text input, so listen on the way down.
    document.addEventListener("keydown", escape, true);
    return () => document.removeEventListener("keydown", escape, true);
  }, [close]);

  async function send(side: Side) {
    const amount = Number(quantity);
    if (!Number.isInteger(amount) || amount < 1 || amount > 10000)
      return setProblem("Enter a whole quantity from 1 to 10000.");
    const what = `${side} ${amount}`;
    if (intent.current.what !== what) intent.current = { what, ref: reference() };
    setBusy(true);
    setProblem("");
    try {
      await session.place(symbol, side, amount, intent.current.ref);
      close();
    } catch {
      setBusy(false);
      setProblem("The order was not confirmed. Try again: it will not be sent twice.");
    }
  }

  return (
    <View
      style={{
        gap: 8,
        padding: 12,
        borderTopWidth: 1,
        borderColor: theme.line,
        backgroundColor: theme.card,
      }}
    >
      <Text role="heading" style={{ color: theme.text, fontWeight: "700" }}>
        Order {symbol}
      </Text>
      <Field
        label="Quantity"
        value={quantity}
        onChangeText={setQuantity}
        keyboardType="number-pad"
        autoFocus
      />
      <Notice text={problem} color={theme.warn} />
      <View style={{ flexDirection: "row", gap: 8, flexWrap: "wrap" }}>
        <Button kind="main" label="Buy" disabled={busy} onPress={() => void send("buy")} />
        <Button kind="main" label="Sell" disabled={busy} onPress={() => void send("sell")} />
        <Button label="Cancel" onPress={close} />
      </View>
    </View>
  );
}
