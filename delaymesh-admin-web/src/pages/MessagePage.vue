<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { computed, ref } from "vue";
import { useRouter } from "vue-router";
import { getMessage, type Attempt, type MessageDetail } from "../api/admin";
import type { Reply } from "../api/client";
import ConfirmDialog from "../components/ConfirmDialog.vue";
import QueryError from "../components/QueryError.vue";
import StatusTag from "../components/StatusTag.vue";
import TimeText from "../components/TimeText.vue";
import { cancelMessage, isRepeatedClick, redeliverMessage, runningOperation } from "../operations";
import { useQuery } from "../query";
import { labelOf, text } from "../text";

const props = defineProps<{ id: string }>();
const router = useRouter();
/** Browsers resolve these as directories, even if they are encoded. */
const addressable = props.id !== "." && props.id !== "..";
const notFound = ref(!addressable);
const cancelling = ref(false);
const { data, unsupported, problem, loading, load, clear } = useQuery({
  send: (signal) => getMessage(props.id, signal),
  refresh,
  receive,
});
/** A state that is being replaced is outdated, so nothing is done with it any more. */
const locked = computed(() => loading.value || runningOperation.value !== undefined);

function refresh(): void {
  if (addressable) {
    void load();
  }
}

function receive(reply: Reply<MessageDetail>): boolean {
  notFound.value = reply.type === "problem" && reply.problem.code === "MESSAGE_NOT_FOUND";
  if (notFound.value) {
    clear();
  }
  if (notFound.value || (reply.type === "ok" && reply.data.message.status !== "pending")) {
    cancelling.value = false;
  }
  return !notFound.value;
}

function goBack(): void {
  // Back to the page of the list and its filters, if that is where the reader comes from.
  const before: unknown = router.options.history.state.back;
  if (typeof before === "string" && router.resolve(before).name === "messages") {
    router.back();
  } else {
    void router.push({ name: "messages" });
  }
}

function confirmCancel(): void {
  cancelling.value = false;
  void cancelMessage(props.id);
}

function redeliver(event: MouseEvent): void {
  if (!isRepeatedClick(event)) {
    void redeliverMessage(props.id);
  }
}

function durationOf({ started_at: start, finished_at: end }: Attempt): string {
  return start === null ? text.none : `${end - start} ms`;
}

refresh();
</script>

<template>
  <ElButton size="small" @click="goBack">{{ text.back }}</ElButton>
  <h1 class="id">{{ id }}</h1>
  <QueryError v-if="problem" :problem="problem" @retry="load" />
  <p v-if="notFound" class="empty" data-testid="not-found">{{ text.message.notFound }}</p>
  <p v-if="loading && !data" class="hint">{{ text.loading }}</p>
  <div v-if="data" data-testid="message-detail" :aria-busy="loading">
    <div class="toolbar">
      <StatusTag data-testid="status" :value="data.message.status" :labels="text.messageStatus" />
      <ElButton
        v-if="data.message.status === 'pending'"
        data-testid="cancel"
        :disabled="locked"
        @click="cancelling = true"
        >{{ text.actions.cancel }}</ElButton
      >
      <ElButton
        v-if="data.message.status === 'failed'"
        data-testid="redeliver"
        :disabled="locked"
        @click="redeliver"
        >{{ text.actions.redeliver }}</ElButton
      >
    </div>
    <dl>
      <dt>{{ text.message.deliverAt }}</dt>
      <dd><TimeText :value="data.message.deliver_at" /></dd>
      <dt>{{ text.message.nextAttemptAt }}</dt>
      <dd><TimeText :value="data.message.next_attempt_at" /></dd>
      <dt>{{ text.message.deliveredAt }}</dt>
      <dd><TimeText :value="data.message.delivered_at" /></dd>
      <dt>{{ text.message.createdAt }}</dt>
      <dd><TimeText :value="data.message.created_at" /></dd>
      <dt>{{ text.message.sinkType }}</dt>
      <dd>{{ data.message.sink_type }}</dd>
      <dt>{{ text.message.businessTag }}</dt>
      <dd>{{ data.message.business_tag ?? text.none }}</dd>
      <dt>{{ text.message.retryCount }}</dt>
      <dd>{{ data.message.retry_count }}</dd>
      <dt>{{ text.message.lastError }}</dt>
      <dd>{{ data.message.last_error ?? text.none }}</dd>
    </dl>
    <h2>{{ text.attempts.title }}</h2>
    <p v-if="unsupported" class="warning" data-testid="unsupported">
      {{ text.attempts.unsupported }}
    </p>
    <p v-else-if="data.attempts.length === 0" class="empty">{{ text.attempts.empty }}</p>
    <div v-else class="table" tabindex="0" role="region" :aria-label="text.attempts.title">
      <table>
        <thead>
          <tr>
            <th scope="col">{{ text.attempts.number }}</th>
            <th scope="col">{{ text.attempts.startedAt }}</th>
            <th scope="col">{{ text.attempts.finishedAt }}</th>
            <th scope="col">{{ text.attempts.duration }}</th>
            <th scope="col">{{ text.attempts.result }}</th>
            <th scope="col">{{ text.attempts.error }}</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="attempt in data.attempts"
            :key="attempt.attempt"
            :data-testid="`attempt-${attempt.attempt}`"
          >
            <td class="number">{{ attempt.attempt }}</td>
            <td><TimeText :value="attempt.started_at" /></td>
            <td><TimeText :value="attempt.finished_at" /></td>
            <td class="number">{{ durationOf(attempt) }}</td>
            <td>{{ labelOf(text.attempts.results, attempt.result) }}</td>
            <td class="text">
              <div v-if="attempt.error_code">{{ attempt.error_code }}</div>
              <div v-if="attempt.error_summary">{{ attempt.error_summary }}</div>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>

  <ConfirmDialog
    v-if="cancelling"
    :title="text.confirm.cancelTitle"
    :explanation="text.confirm.cancel(id)"
    :action="text.confirm.cancelButton"
    @close="cancelling = false"
    @confirm="confirmCancel"
  />
</template>
