import { useState } from "react";
import { ScrollView, Text, View } from "react-native";
import type { Controller, State } from "../controller";
import { Button, Field, Notice } from "./parts";
import { useTheme } from "./theme";

export function SignIn({ controller, state }: { controller: Controller; state: State }) {
  const theme = useTheme();
  const [name, setName] = useState("");
  const [password, setPassword] = useState("");
  const submit = () => {
    if (!state.busy) void controller.signIn(name, password);
  };
  return (
    <ScrollView
      keyboardShouldPersistTaps="handled"
      contentContainerStyle={{ padding: 16, gap: 14, maxWidth: 420, width: "100%" }}
      style={{ alignSelf: "center", width: "100%" }}
    >
      <Text role="heading" style={{ color: theme.text, fontSize: 26, fontWeight: "700" }}>
        {state.switching ? "Switch user" : "Tidebook"}
      </Text>
      <Notice text={state.message} color={theme.warn} />
      <Field label="Name" value={name} onChangeText={setName} onSubmitEditing={submit} />
      <Field
        label="Password"
        value={password}
        onChangeText={setPassword}
        onSubmitEditing={submit}
        secureTextEntry
      />
      <View style={{ flexDirection: "row", gap: 8, flexWrap: "wrap" }}>
        <Button
          kind="main"
          label={state.busy ? "Signing in" : "Sign in"}
          disabled={state.busy}
          onPress={submit}
        />
        {state.switching && <Button label="Cancel" onPress={() => controller.cancelSwitch()} />}
      </View>
      <Text style={{ color: theme.quiet }}>Demo accounts: ada or ben, password demo.</Text>
    </ScrollView>
  );
}
