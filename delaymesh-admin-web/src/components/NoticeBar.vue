<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { closeNotice, notice, runningOperation } from "../operations";
import { text } from "../text";
</script>

<template>
  <div role="status">
    <p v-if="runningOperation" class="hint">{{ runningOperation }}</p>
    <div
      v-if="notice"
      class="notice"
      :class="notice.messages ? undefined : `outcome-${notice.outcome}`"
    >
      <div class="notice-content">
        <p data-testid="notice" :data-value="notice.outcome">
          {{ notice.text }} <span v-if="notice.details" class="details">{{ notice.details }}</span>
        </p>
        <ul v-if="notice.messages" tabindex="0" :aria-label="notice.text">
          <li
            v-for="message in notice.messages"
            :key="message.messageId"
            :class="`outcome-${message.outcome}`"
            :data-testid="`result-${message.messageId}`"
            :data-value="message.outcome"
          >
            {{ message.text }}
            <span v-if="message.details" class="details">{{ message.details }}</span>
          </li>
        </ul>
      </div>
      <ElButton size="small" @click="closeNotice">{{ text.close }}</ElButton>
    </div>
  </div>
</template>
