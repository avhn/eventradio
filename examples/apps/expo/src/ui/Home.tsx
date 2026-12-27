import { useCallback, useState } from "react";
import { FlatList, Text, View } from "react-native";
import type { Controller } from "../controller";
import type { Session } from "../session";
import { ConnectionBar } from "./ConnectionBar";
import { OrderForm } from "./OrderForm";
import { Orders } from "./Orders";
import { Button, Field, Notice, useWatched } from "./parts";
import { PriceRow, rowHeight } from "./PriceRow";
import { useTheme } from "./theme";
import { TryIt } from "./TryIt";

const tabs = ["Prices", "Watching", "Orders"] as const;

export function Home({ controller, session }: { controller: Controller; session: Session }) {
  const theme = useTheme();
  const [tab, setTab] = useState<(typeof tabs)[number]>("Prices");
  const [search, setSearch] = useState("");
  const [chosen, setChosen] = useState<string | null>(null);
  const close = useCallback(() => setChosen(null), []);
  const list = useWatched(session.instruments);
  const watch = useWatched(session.watch);
  const notice = useWatched(session.notice);
  const failed = useWatched(session.loadFailed);

  const wanted = search.trim().toLowerCase();
  const rows = (list ?? []).filter(
    (item) =>
      (tab !== "Watching" || watch.has(item.symbol)) &&
      (!wanted || `${item.symbol} ${item.name}`.toLowerCase().includes(wanted)),
  );
  const empty = failed
    ? "The list could not be loaded."
    : !list
      ? "Loading prices"
      : tab === "Watching" && !wanted
        ? "Nothing watched yet. Press a star under Prices."
        : "Nothing matches.";

  return (
    <View style={{ flex: 1, width: "100%", maxWidth: 640, alignSelf: "center" }}>
      <View style={{ padding: 12, gap: 10 }}>
        <Text
          role="heading"
          numberOfLines={1}
          style={{ color: theme.text, fontSize: 20, fontWeight: "700" }}
        >
          {session.account.name}
        </Text>
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
          <Button label="Switch user" onPress={() => controller.askSwitch()} />
          <Button label="Sign out" onPress={() => void controller.signOut()} />
        </View>
        <ConnectionBar session={session} />
        <View style={{ flexDirection: "row", gap: 8, flexWrap: "wrap" }}>
          {tabs.map((name) => (
            <Button key={name} label={name} selected={tab === name} onPress={() => setTab(name)} />
          ))}
        </View>
        {tab !== "Orders" && <Field label="Search" value={search} onChangeText={setSearch} />}
        <Notice text={notice} />
        {failed && <Button label="Load again" onPress={() => void session.load()} />}
      </View>
      {tab === "Orders" ? (
        <Orders session={session} />
      ) : (
        <FlatList
          data={rows}
          extraData={watch}
          keyExtractor={(item) => item.symbol}
          keyboardShouldPersistTaps="handled"
          initialNumToRender={12}
          windowSize={5}
          getItemLayout={(_, index) => ({
            length: rowHeight,
            offset: rowHeight * index,
            index,
          })}
          ListEmptyComponent={<Text style={{ color: theme.quiet, padding: 12 }}>{empty}</Text>}
          renderItem={({ item }) => (
            <PriceRow
              session={session}
              item={item}
              watched={watch.has(item.symbol)}
              open={setChosen}
            />
          )}
          style={{ flex: 1 }}
        />
      )}
      {chosen && <OrderForm key={chosen} session={session} symbol={chosen} close={close} />}
      <View style={{ padding: 12, borderTopWidth: 1, borderColor: theme.line }}>
        <TryIt session={session} />
      </View>
    </View>
  );
}
