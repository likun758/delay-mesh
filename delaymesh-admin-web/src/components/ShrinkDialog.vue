<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton, ElInput } from "element-plus";
import { computed, ref, useTemplateRef } from "vue";
import { getCluster } from "../api/admin";
import { isRepeatedClick, runningOperation, shrinkTimeWheels } from "../operations";
import { useQuery } from "../query";
import { text } from "../text";
import BaseDialog from "./BaseDialog.vue";
import QueryError from "./QueryError.vue";
import StaleHint from "./StaleHint.vue";

/** The largest number that the API accepts. */
const MAX_COUNT = 2 ** 31 - 1;

const emit = defineEmits<{ close: [] }>();
const input = useTemplateRef("input");
const nodeCount = ref("");
const error = ref<string>();
const { data: cluster, problem, load } = useQuery({ send: getCluster });
const readyCount = computed(
  () => cluster.value?.nodes.filter((node) => node.status === "ready").length ?? text.none,
);
void load();

async function submit(event: MouseEvent): Promise<void> {
  if (isRepeatedClick(event)) {
    return;
  }
  const entered = nodeCount.value.trim();
  if (!/^[1-9]\d*$/.test(entered) || Number(entered) > MAX_COUNT) {
    error.value = text.shrink.invalid;
    return;
  }
  error.value = undefined;
  const notice = await shrinkTimeWheels(Number(entered));
  if (notice?.outcome === "conflict") {
    error.value = `${notice.text} ${notice.details}`;
  } else if (notice) {
    emit("close");
  }
}
</script>

<template>
  <BaseDialog :title="text.shrink.title" @close="emit('close')" @opened="input?.focus()">
    <p>{{ text.shrink.explanation }}</p>
    <p>
      {{ text.shrink.readyCount }}
      <strong data-testid="shrink-ready-count">{{ readyCount }}</strong>
    </p>
    <StaleHint v-if="cluster" :state="cluster" />
    <QueryError v-if="problem" :problem="problem" @retry="load" />
    <label class="field">
      {{ text.shrink.nodeCount }}
      <ElInput
        ref="input"
        v-model="nodeCount"
        inputmode="numeric"
        data-testid="shrink-node-count"
        :aria-invalid="error !== undefined"
        aria-describedby="shrink-error"
      />
    </label>
    <p id="shrink-error" role="alert">
      <span v-if="error" class="invalid" data-testid="shrink-error">{{ error }}</span>
    </p>
    <template #footer>
      <ElButton data-testid="confirm-cancel" @click="emit('close')">{{ text.close }}</ElButton>
      <ElButton
        type="primary"
        data-testid="confirm"
        :disabled="runningOperation !== undefined"
        @click="submit"
        >{{ text.shrink.submit }}</ElButton
      >
    </template>
  </BaseDialog>
</template>
