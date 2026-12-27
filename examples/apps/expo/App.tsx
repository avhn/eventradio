import { StatusBar } from "expo-status-bar";
import { useEffect, useState } from "react";
import { Text } from "react-native";
import { SafeAreaProvider, SafeAreaView } from "react-native-safe-area-context";
import { server } from "./src/config";
import { createController } from "./src/controller";
import { hints } from "./src/hints";
import { lifecycle } from "./src/lifecycle";
import { Home } from "./src/ui/Home";
import { useWatched } from "./src/ui/parts";
import { SignIn } from "./src/ui/SignIn";
import { useTheme } from "./src/ui/theme";
import { vault } from "./src/vault";

export default function App() {
  const theme = useTheme();
  const [controller] = useState(() => createController({ server, vault, lifecycle, hints }));
  const state = useWatched(controller.state);
  useEffect(() => void controller.start(), [controller]);
  const { session, switching, starting } = state;
  return (
    <SafeAreaProvider>
      <SafeAreaView style={{ flex: 1, backgroundColor: theme.page }}>
        <StatusBar style="auto" />
        {starting ? (
          <Text style={{ color: theme.quiet, padding: 16 }}>Starting</Text>
        ) : session && !switching ? (
          // A new sign-in starts with a fresh screen.
          <Home key={session.audience} controller={controller} session={session} />
        ) : (
          <SignIn controller={controller} state={state} />
        )}
      </SafeAreaView>
    </SafeAreaProvider>
  );
}
