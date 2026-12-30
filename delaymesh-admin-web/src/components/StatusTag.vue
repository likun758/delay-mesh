<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { labelOf } from "../text";

/** A state as the API returns it, with the word for it in the language of the reader. */
defineProps<{ value: string; labels: Record<string, string> }>();
</script>

<template>
  <span class="tag" :data-value="value">{{ labelOf(labels, value) }}</span>
</template>
