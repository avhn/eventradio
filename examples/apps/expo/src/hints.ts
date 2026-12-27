import * as Notifications from "expo-notifications";
import type { Hint } from "eventradio/push";
import type { Listen } from "./session";

Notifications.setNotificationHandler({
  handleNotification: () =>
    Promise.resolve({
      shouldShowBanner: true,
      shouldShowList: true,
      shouldPlaySound: false,
      shouldSetBadge: false,
    }),
});

/** Read the data of notifications that arrive or are tapped. */
export const hints: Listen = (receive) => {
  const arrived = Notifications.addNotificationReceivedListener((notice) =>
    receive(notice.request.content.data),
  );
  const tapped = Notifications.addNotificationResponseReceivedListener(({ notification }) =>
    receive(notification.request.content.data),
  );
  return () => {
    arrived.remove();
    tapped.remove();
  };
};

/** Show a local notification, shaped like the push that a real server would send. */
export async function testHint(hint: Hint): Promise<string> {
  const { granted } = await Notifications.requestPermissionsAsync();
  if (!granted) return "Allow notifications to try this.";
  await Notifications.scheduleNotificationAsync({
    content: { title: "Tidebook", body: "Check your orders", data: { ...hint } },
    trigger: null,
  });
  return "";
}
