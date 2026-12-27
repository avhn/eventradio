<script setup lang="ts">
import { computed } from "vue";
import { useStatus, useValue } from "eventradio/vue";
import { describe } from "../status.ts";
import { useSession } from "../stores/session.ts";
import Room from "./Room.vue";

const emit = defineEmits<{ switch: [] }>();
const session = useSession();
const connection = useStatus(() => session.status);
const inbox = useValue(() => (session.name ? session.events?.inbox(session.name) : undefined));
const banner = computed(() => describe(connection.value, session.renewing));
const unread = (room: string) => (room === session.room ? 0 : (inbox.value?.state[room] ?? 0));
const open = computed(() => session.rooms.find((r) => r.id === session.room));
</script>

<template>
  <div class="app">
    <header>
      <strong>Plot Talk</strong>
      <span class="who">{{ session.name }}</span>
      <button type="button" class="plain" @click="emit('switch')">Switch user</button>
      <button type="button" class="plain" @click="session.signOut()">Sign out</button>
    </header>
    <p class="banner" role="status">{{ banner }}</p>
    <nav aria-label="Rooms">
      <button
        v-for="room in session.rooms"
        :key="room.id"
        type="button"
        class="room"
        :aria-current="room.id === session.room ? 'page' : undefined"
        @click="session.room = room.id"
      >
        {{ room.title }}
        <span v-if="unread(room.id)" class="badge">
          {{ unread(room.id) }}<span class="hidden"> unread</span>
        </span>
      </button>
    </nav>
    <Room v-if="open" :key="open.id" :room="open" />
    <details class="demo">
      <summary>Demo controls</summary>
      <button type="button" @click="session.demo('reply')">Someone else writes here</button>
      <button type="button" @click="session.demo('outage')">Drop the connection</button>
      <button type="button" @click="session.demo('expire')">Expire my access token</button>
      <button type="button" @click="session.demo('end')">End my login on the server</button>
    </details>
  </div>
</template>
