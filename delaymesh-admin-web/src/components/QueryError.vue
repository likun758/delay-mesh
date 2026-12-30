<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { computed } from "vue";
import type { Problem } from "../api/client";
import { describeAnswer, text } from "../text";

const props = defineProps<{ problem: Problem }>();
const emit = defineEmits<{ retry: [] }>();
const explanation = computed(() => {
  const { reason, message } = props.problem;
  return reason === "refused" ? message : text.problem[reason];
});
</script>

<template>
  <div class="error" role="alert" data-testid="error">
    <p>
      <strong>{{ text.problem.title }}</strong>
    </p>
    <p>
      {{ explanation }} <span class="details">{{ describeAnswer(problem) }}</span>
    </p>
    <ElButton size="small" data-testid="retry" @click="emit('retry')">{{ text.retry }}</ElButton>
  </div>
</template>
