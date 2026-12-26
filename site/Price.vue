<script setup lang="ts">
import type { Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/vue";

const props = defineProps<{ quote: Channel<number> }>();
const quote = () => props.quote;
const value = useValue(quote);
const status = useStatus(() => quote().status);
</script>

<template>
  <strong>{{ value?.toFixed(2) ?? "..." }}</strong>
  <span :data-state="status.freshness">{{ status.freshness }}</span>
</template>
