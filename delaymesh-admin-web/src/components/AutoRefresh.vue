<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElSwitch } from "element-plus";
import { onScopeDispose, ref, watch } from "vue";
import { text } from "../text";

const INTERVAL = 10_000;

const props = defineProps<{ loading: boolean }>();
const emit = defineEmits<{ refresh: [] }>();
const enabled = ref(false);
let timer: ReturnType<typeof setInterval> | undefined;

function refresh(): void {
  // A query that waits for a token is loading as well.
  if (!props.loading) {
    emit("refresh");
  }
}

function restart(): void {
  clearInterval(timer);
  if (enabled.value && !document.hidden) {
    timer = setInterval(refresh, INTERVAL);
  }
}

function changeVisibility(): void {
  restart();
  if (enabled.value && !document.hidden) {
    refresh();
  }
}

watch(enabled, restart);
document.addEventListener("visibilitychange", changeVisibility);
onScopeDispose(() => {
  clearInterval(timer);
  document.removeEventListener("visibilitychange", changeVisibility);
});
</script>

<template>
  <ElSwitch
    v-model="enabled"
    data-testid="auto-refresh"
    :aria-label="text.autoRefresh"
    :active-text="text.autoRefresh"
  />
</template>
