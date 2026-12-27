import { useSyncExternalStore, type ReactNode } from "react";
import {
  Pressable,
  Text,
  TextInput,
  View,
  type PressableStateCallbackType,
  type TextInputProps,
} from "react-native";
import type { Watched } from "../value";
import { useTheme } from "./theme";

export function useWatched<T>(watched: Watched<T>): T {
  return useSyncExternalStore(watched.subscribe, watched.get, watched.get);
}

/** React Native for Web also reports keyboard focus. */
export type Pressed = PressableStateCallbackType & { readonly focused?: boolean };

export function Button(props: {
  readonly label: string;
  readonly onPress: () => void;
  readonly kind?: "main" | "plain";
  readonly selected?: boolean;
  readonly disabled?: boolean;
  readonly children?: ReactNode;
}) {
  const theme = useTheme();
  const filled = props.kind === "main" || props.selected;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ selected: !!props.selected, disabled: !!props.disabled }}
      aria-pressed={props.selected}
      disabled={props.disabled}
      onPress={props.onPress}
      style={({ pressed, focused }: Pressed) => ({
        minHeight: 44,
        paddingHorizontal: 14,
        borderRadius: 8,
        borderWidth: 2,
        borderColor: focused ? theme.focus : filled ? theme.accent : theme.line,
        backgroundColor: filled ? theme.accent : theme.card,
        alignItems: "center",
        justifyContent: "center",
        opacity: props.disabled ? 0.5 : pressed ? 0.7 : 1,
      })}
    >
      <Text style={{ color: filled ? theme.onAccent : theme.text, fontWeight: "600" }}>
        {props.label}
      </Text>
    </Pressable>
  );
}

export function Field(props: TextInputProps & { readonly label: string }) {
  const theme = useTheme();
  const { label, ...input } = props;
  return (
    <View style={{ gap: 4 }}>
      <Text style={{ color: theme.quiet }}>{label}</Text>
      <TextInput
        accessibilityLabel={label}
        autoCapitalize="none"
        autoCorrect={false}
        {...input}
        style={{
          minHeight: 44,
          borderWidth: 1,
          borderColor: theme.line,
          borderRadius: 8,
          paddingHorizontal: 12,
          color: theme.text,
          backgroundColor: theme.card,
          fontSize: 16,
        }}
      />
    </View>
  );
}

/** Text that a screen reader announces when it changes. */
export function Notice({ text, color }: { readonly text: string; readonly color?: string }) {
  const theme = useTheme();
  return (
    <View accessibilityLiveRegion="polite" role="status">
      {text ? <Text style={{ color: color ?? theme.text }}>{text}</Text> : null}
    </View>
  );
}
