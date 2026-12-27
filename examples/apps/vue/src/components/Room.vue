<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, useTemplateRef, watch } from "vue";
import { useStatus, useValue } from "eventradio/vue";
import { historyLength, textLength, type Message, type Room } from "../../shared/chat.ts";
import { age } from "../status.ts";
import { useSession } from "../stores/session.ts";

const props = defineProps<{ room: Room }>();
const session = useSession();
const messages = () => session.events?.message(props.room.id);
const history = useValue(messages);
const health = useStatus(() => messages()?.status);
const presence = () => session.events?.presence(props.room.id);
const present = useValue(presence);
const attendance = useStatus(() => presence()?.status);
const note = computed(() => age(health.value));
const list = useTemplateRef("list");
const input = useTemplateRef("input");
const error = ref("");
const sending = ref(false);
const canSend = computed(() => !sending.value && !!session.drafts[props.room.id]?.trim());

// HTTP can confirm a post while live updates are down. Replay uses the same message ids.
const sent = ref<Message[]>([]);
const visible = computed(() => {
  const known = history.value?.state ?? [];
  if (!sent.value.length) return known;
  const extra = sent.value.filter((post) => !known.some((message) => message.id === post.id));
  return [...known, ...extra].slice(-historyLength);
});
watch(health, (state) => {
  if (sent.value.length && state?.freshness === "current") sent.value = [];
});

// Only what is on a visible screen counts as read.
function mark() {
  const at = history.value?.at;
  if (at && typeof at !== "number" && document.visibilityState === "visible")
    session.markRead(props.room.id, at.seq);
}
watch(() => history.value?.at, mark, { immediate: true });
watch(
  visible,
  async () => {
    await nextTick();
    list.value?.lastElementChild?.scrollIntoView?.({ block: "nearest" });
  },
  { immediate: true },
);
onMounted(() => {
  if (document.activeElement === document.body) input.value?.focus();
  document.addEventListener("visibilitychange", mark);
});
onUnmounted(() => document.removeEventListener("visibilitychange", mark));

async function send() {
  if (!canSend.value) return;
  input.value?.focus();
  sending.value = true;
  error.value = "";
  try {
    const posted = await session.send();
    if (posted && health.value?.freshness !== "current") {
      sent.value = [...sent.value, posted].slice(-historyLength);
    }
  } catch {
    error.value = "Not sent. Your text is still here, try again.";
  } finally {
    sending.value = false;
  }
}

const time = (at: number) =>
  new Date(at).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
</script>

<template>
  <main class="chat">
    <h1>{{ room.title }}</h1>
    <p class="quiet">
      {{ attendance?.freshness === "stale" ? "Last seen here" : "Here now" }}:
      {{ present?.state.join(", ") || "checking" }}
    </p>
    <p v-if="note" class="note" role="status">{{ note }}</p>
    <ol
      ref="list"
      class="messages"
      :class="{ stale: health?.freshness === 'stale' }"
      tabindex="0"
      aria-label="Messages"
      aria-live="polite"
    >
      <li v-for="message in visible" :key="message.id">
        <b>{{ message.author }}</b>
        <time :datetime="new Date(message.sentAt).toISOString()">{{ time(message.sentAt) }}</time>
        <p>{{ message.text }}</p>
      </li>
    </ol>
    <p v-if="error" class="error" role="alert">{{ error }}</p>
    <form @submit.prevent="send">
      <label class="hidden" for="text">Message to {{ room.title }}</label>
      <input
        ref="input"
        id="text"
        v-model="session.drafts[room.id]"
        :maxlength="textLength"
        :placeholder="`Message ${room.title}`"
        autocomplete="off"
      />
      <button type="submit" :disabled="!canSend">Send</button>
    </form>
  </main>
</template>
