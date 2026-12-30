<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { onSingleClick } from "../operations";
import { text } from "../text";
import BaseDialog from "./BaseDialog.vue";

defineProps<{ title: string; explanation: string; action: string }>();
const emit = defineEmits<{ close: []; confirm: [] }>();
</script>

<template>
  <BaseDialog :title="title" @close="emit('close')">
    <p>{{ explanation }}</p>
    <template #footer>
      <ElButton data-testid="confirm-cancel" @click="emit('close')">{{ text.close }}</ElButton>
      <ElButton
        type="primary"
        data-testid="confirm"
        @click="onSingleClick($event, () => emit('confirm'))"
        >{{ action }}</ElButton
      >
    </template>
  </BaseDialog>
</template>
