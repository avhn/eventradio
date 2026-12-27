import { useState } from "react";
import { View } from "react-native";
import { testHint } from "../hints";
import type { Session } from "../session";
import { Button, Notice } from "./parts";

/** Cause the failures that are hard to wait for. A real app has none of these. */
export function TryIt({ session }: { readonly session: Session }) {
  const [open, setOpen] = useState(false);
  const [message, setMessage] = useState("");
  const demo = async (action: "drop" | "expire" | "end") => {
    setMessage("");
    try {
      await session.api.request(`/demo/${action}`, { method: "POST" });
    } catch {
      setMessage("The server did not answer.");
    }
  };
  const hint = async () => {
    const order = session.orders.value.getSnapshot()?.state[0];
    if (!order) return setMessage("Place an order first.");
    setMessage(await testHint({ audience: session.audience, id: order.id }));
  };
  return (
    <View style={{ gap: 8 }}>
      <View style={{ flexDirection: "row", gap: 8, flexWrap: "wrap" }}>
        <Button label="Try failures" selected={open} onPress={() => setOpen(!open)} />
        {open && (
          <>
            <Button label="Drop connection" onPress={() => void demo("drop")} />
            <Button label="Expire token" onPress={() => void demo("expire")} />
            <Button label="End sign-in" onPress={() => void demo("end")} />
            <Button label="Test push hint" onPress={() => void hint()} />
          </>
        )}
      </View>
      <Notice text={message} />
    </View>
  );
}
