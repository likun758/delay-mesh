<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton, ElInput } from "element-plus";
import { ref, useTemplateRef } from "vue";
import { text } from "../text";
import { parseToken, saveToken } from "../token";
import BaseDialog from "./BaseDialog.vue";

const input = useTemplateRef("input");
const entered = ref("");
const invalid = ref(false);

function submit(): void {
  const token = parseToken(entered.value);
  invalid.value = token === undefined;
  if (token !== undefined) {
    saveToken(token);
  }
}
</script>

<template>
  <BaseDialog :title="text.token.title" permanent @opened="input?.focus()">
    <form @submit.prevent="submit">
      <p>{{ text.token.explanation }}</p>
      <label class="field">
        {{ text.token.label }}
        <ElInput
          ref="input"
          v-model="entered"
          type="password"
          autocomplete="off"
          data-testid="token-input"
          :aria-invalid="invalid"
          aria-describedby="token-error"
        />
      </label>
      <p id="token-error" role="alert">
        <span v-if="invalid" class="invalid" data-testid="token-error">{{
          text.token.invalid
        }}</span>
      </p>
      <div class="buttons">
        <ElButton type="primary" native-type="submit" data-testid="token-submit">{{
          text.token.submit
        }}</ElButton>
      </div>
    </form>
  </BaseDialog>
</template>
