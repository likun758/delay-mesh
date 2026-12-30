<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElDialog } from "element-plus";

/**
 * A dialog that is open as long as it exists, so it disappears together with its page. Nothing in
 * it has the focus at first, so that pressing a key once too often confirms nothing. The dialog
 * takes the focus itself, so an input can only have it after `opened`.
 */
defineProps<{ title: string; permanent?: boolean }>();
const emit = defineEmits<{ close: []; opened: [] }>();
</script>

<template>
  <ElDialog
    :model-value="true"
    :title="title"
    :show-close="false"
    :close-on-click-modal="false"
    :close-on-press-escape="!permanent"
    :before-close="() => emit('close')"
    width="min(520px, calc(100vw - 32px))"
    append-to-body
    @opened="emit('opened')"
  >
    <slot />
    <template v-if="$slots.footer" #footer><slot name="footer" /></template>
  </ElDialog>
</template>
