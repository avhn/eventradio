<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, useTemplateRef } from "vue";
import { SignInError } from "../auth.ts";
import { useSession } from "../stores/session.ts";

const props = defineProps<{ switching?: boolean }>();
const emit = defineEmits<{ done: [] }>();
const session = useSession();
const name = ref(session.expired);
const password = ref("");
const error = ref("");
const busy = ref(false);
const first = useTemplateRef("first");
const secretField = useTemplateRef("secretField");

onMounted(() => (name.value ? secretField.value : first.value)?.focus());
// A form that has left the screen, by Cancel or an expired login, signs nobody in.
onBeforeUnmount(session.cancelSignIn);

async function submit() {
  busy.value = true;
  error.value = "";
  try {
    await session.signIn(name.value.trim(), password.value);
    emit("done");
  } catch (cause) {
    secretField.value?.focus();
    error.value =
      cause instanceof SignInError ? cause.message : "Cannot reach the server. Try again.";
  } finally {
    busy.value = false;
  }
}
</script>

<template>
  <main class="sign-in">
    <form @submit.prevent="submit">
      <h1>{{ props.switching ? "Switch user" : "Plot Talk" }}</h1>
      <p v-if="session.expired" role="alert">
        Your login ended. Sign in again to continue where you were.
      </p>
      <p class="quiet">Demo accounts: Noor, Ivo, Tamsin. Passphrase: sunflower.</p>
      <label>Name <input ref="first" v-model="name" autocomplete="username" required /></label>
      <label>
        Passphrase
        <input
          ref="secretField"
          v-model="password"
          type="password"
          autocomplete="current-password"
          required
        />
      </label>
      <p v-if="error" class="error" role="alert">{{ error }}</p>
      <button type="submit" :disabled="busy">{{ busy ? "Signing in" : "Sign in" }}</button>
      <button v-if="props.switching" type="button" class="plain" @click="emit('done')">
        Cancel
      </button>
    </form>
  </main>
</template>
