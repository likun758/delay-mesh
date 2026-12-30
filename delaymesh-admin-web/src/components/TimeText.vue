<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { text } from "../text";
import { exactTime, formatTime } from "../time";

defineProps<{ value: number | null }>();
</script>

<template>
  <span v-if="value === null">{{ text.none }}</span>
  <time v-else class="time" :title="exactTime(value)" :datetime="new Date(value).toISOString()">{{
    formatTime(value)
  }}</time>
</template>
