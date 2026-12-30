<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { text } from "../text";
import TimeText from "./TimeText.vue";

defineProps<{ state: { connected: boolean; updated_at: number } }>();
</script>

<template>
  <p v-if="!state.connected" class="warning" data-testid="stale">
    {{ text.stale }} {{ text.updatedAt }} <TimeText :value="state.updated_at" />
  </p>
</template>
