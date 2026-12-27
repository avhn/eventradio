<script setup lang="ts">
import { ref, watch } from "vue";
import Chat from "./components/Chat.vue";
import SignIn from "./components/SignIn.vue";
import { useSession } from "./stores/session.ts";

const session = useSession();
const switching = ref(false);
// A login that ends takes the wish to switch away from it along.
watch(
  () => session.name,
  (name) => {
    if (!name) switching.value = false;
  },
);
</script>

<template>
  <SignIn v-if="!session.name" @done="switching = false" />
  <SignIn v-else-if="switching" switching @done="switching = false" />
  <!-- A new key for each person: nothing on screen is carried over. -->
  <Chat v-else :key="session.name" @switch="switching = true" />
</template>
