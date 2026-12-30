<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton, ElInput, ElOption, ElSelect } from "element-plus";
import { computed, ref, useTemplateRef, watch } from "vue";
import { useRouter, type LocationQuery } from "vue-router";
import MessageTable from "../components/MessageTable.vue";
import {
  filtersOfForm,
  filtersOfQuery,
  formOfFilters,
  keyOfFilters,
  LIMITS,
  queryOfFilters,
  STATUSES,
  type RangeError,
} from "../filters";
import { text } from "../text";

const props = defineProps<{ query: LocationQuery }>();
const router = useRouter();
const table = useTemplateRef("table");

/** The address decides about the filters. Searching only changes the address. */
const filters = computed(() => filtersOfQuery(props.query));
const form = ref(formOfFilters(filters.value));
const error = ref<RangeError>();
const messageId = ref("");
watch(filters, (changed) => {
  form.value = formOfFilters(changed);
  error.value = undefined;
});

function search(): void {
  const wanted = filtersOfForm(form.value, filters.value);
  if (typeof wanted === "string") {
    error.value = wanted;
    return;
  }
  error.value = undefined;
  if (keyOfFilters(wanted) === keyOfFilters(filters.value)) {
    table.value?.loadFirst();
  } else {
    void router.push({ name: "messages", query: queryOfFilters(wanted) });
  }
}

function open(): void {
  const id = messageId.value.trim();
  if (id) {
    void router.push({ name: "message", params: { id } });
  }
}
</script>

<template>
  <h1>{{ text.navigation.messages }}</h1>
  <form class="filters" :aria-label="text.filter.label" @submit.prevent="search">
    <label class="field">
      {{ text.filter.from }}
      <ElInput
        v-model="form.from"
        class="time-input"
        placeholder="YYYY-MM-DD HH:mm:ss"
        data-testid="filter-from"
        :aria-invalid="error !== undefined"
        aria-describedby="filter-error"
      />
    </label>
    <label class="field">
      {{ text.filter.to }}
      <ElInput
        v-model="form.to"
        class="time-input"
        placeholder="YYYY-MM-DD HH:mm:ss"
        data-testid="filter-to"
        :aria-invalid="error !== undefined"
        aria-describedby="filter-error"
      />
    </label>
    <div class="field">
      <span aria-hidden="true">{{ text.filter.status }}</span>
      <ElSelect
        v-model="form.status"
        class="status-input"
        data-testid="filter-status"
        :aria-label="text.filter.status"
        :empty-values="[null, undefined]"
      >
        <ElOption value="" :label="text.filter.all" />
        <ElOption
          v-for="status in STATUSES"
          :key="status"
          :value="status"
          :label="text.messageStatus[status]"
        />
      </ElSelect>
    </div>
    <label class="field">
      {{ text.filter.sinkType }}
      <ElInput v-model="form.sinkType" class="short-input" data-testid="filter-sink-type" />
    </label>
    <label class="field">
      {{ text.filter.businessTag }}
      <ElInput v-model="form.businessTag" data-testid="filter-business-tag" />
    </label>
    <div class="field">
      <span aria-hidden="true">{{ text.filter.limit }}</span>
      <ElSelect
        v-model="form.limit"
        class="limit-input"
        data-testid="filter-limit"
        :aria-label="text.filter.limit"
      >
        <ElOption v-for="limit in LIMITS" :key="limit" :value="limit" :label="String(limit)" />
      </ElSelect>
    </div>
    <ElButton type="primary" native-type="submit" data-testid="filter-search">{{
      text.filter.search
    }}</ElButton>
    <p id="filter-error" class="wide" role="alert">
      <span v-if="error" class="invalid" data-testid="filter-error">{{
        text.filter.errors[error]
      }}</span>
    </p>
    <p v-if="filters.from === undefined" class="hint wide" data-testid="range-hint">
      {{ text.filter.rangeHint }}
    </p>
  </form>
  <form class="open-message" @submit.prevent="open">
    <label class="field">
      {{ text.filter.open }}
      <ElInput v-model="messageId" data-testid="open-message-id" />
    </label>
  </form>
  <!-- With other filters nothing of the old list is left: rows, pages, selection or dialog. -->
  <MessageTable :key="keyOfFilters(filters)" ref="table" :filters="filters" />
</template>
