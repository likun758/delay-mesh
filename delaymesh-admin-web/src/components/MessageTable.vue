<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { computed, ref, shallowRef } from "vue";
import { onBeforeRouteLeave, RouterLink } from "vue-router";
import { listMessages, type MessageList } from "../api/admin";
import type { Reply } from "../api/client";
import type { Filters } from "../filters";
import { leaveList, markVisit, returnToList } from "../listVisits";
import {
  cancelMessage,
  isRepeatedClick,
  redeliverMessage,
  redeliverMessages,
  runningOperation,
} from "../operations";
import { useQuery } from "../query";
import { text } from "../text";
import ConfirmDialog from "./ConfirmDialog.vue";
import QueryError from "./QueryError.vue";
import StatusTag from "./StatusTag.vue";
import TimeText from "./TimeText.vue";

const props = defineProps<{ filters: Filters }>();
const visit = markVisit();

/** The cursors of all pages after the first one, up to the page that is shown. */
const cursors = shallowRef(returnToList(visit));
/** The same for the page that is requested. It only becomes the shown one with its answer. */
let requested = cursors.value;
/** Always a part of the failed messages that are shown. */
const selected = shallowRef<ReadonlySet<string>>(new Set());
/** What the open dialog is about. It only refers to rows that are shown. */
const cancelling = ref<string>();
const redelivering = shallowRef<string[]>();

const { data, unsupported, problem, loading, load } = useQuery({
  send: (signal) => listMessages(props.filters, requested.at(-1), signal),
  refresh,
  receive,
});
/** Rows that are being replaced are outdated, so nothing is done with them any more. */
const locked = computed(() => loading.value || runningOperation.value !== undefined);

function receive(reply: Reply<MessageList>): boolean {
  if (reply.type === "ok") {
    const samePage =
      requested.length === cursors.value.length && requested.at(-1) === cursors.value.at(-1);
    cursors.value = requested;
    selected.value = new Set(
      reply.data.items
        .filter(({ message_id: id, status }) => {
          return samePage && status === "failed" && selected.value.has(id);
        })
        .map((message) => message.message_id),
    );
    closeOutdatedDialogs(reply.data);
  } else if (
    reply.type === "problem" &&
    reply.problem.code === "INVALID_CURSOR" &&
    requested.length > 0
  ) {
    loadFirst();
    return false;
  }
  return true;
}

function closeOutdatedDialogs({ items }: MessageList): void {
  const id = cancelling.value;
  if (!items.some((item) => item.message_id === id && item.status === "pending")) {
    cancelling.value = undefined;
  }
  if (!redelivering.value?.every((selectedId) => selected.value.has(selectedId))) {
    redelivering.value = undefined;
  }
}

function loadPage(wanted: string[]): void {
  requested = wanted;
  void load();
}

function loadFirst(): void {
  loadPage([]);
}

function loadNext(cursor: string): void {
  loadPage([...cursors.value, cursor]);
}

/** Loads the page again, or the one that has just been requested. */
function refresh(): void {
  loadPage(loading.value ? requested : cursors.value);
}

function select(id: string, checked: boolean): void {
  const changed = new Set(selected.value);
  if (checked) {
    changed.add(id);
  } else {
    changed.delete(id);
  }
  selected.value = changed;
}

function confirmCancel(id: string): void {
  cancelling.value = undefined;
  void cancelMessage(id);
}

function redeliver(event: MouseEvent, id: string): void {
  if (!isRepeatedClick(event)) {
    void redeliverMessage(id);
  }
}

async function confirmRedeliver(ids: string[]): Promise<void> {
  redelivering.value = undefined;
  const notice = await redeliverMessages(ids);
  for (const { messageId, outcome } of notice?.messages ?? []) {
    if (outcome === "done") {
      select(messageId, false);
    }
  }
}

onBeforeRouteLeave((to) => {
  if (to.name === "message") {
    leaveList(visit, cursors.value);
  }
});
defineExpose({ loadFirst });
void load();
</script>

<template>
  <QueryError v-if="problem" :problem="problem" @retry="load" />
  <p v-if="filters.status !== 'failed'" class="hint" data-testid="delay-hint">
    {{ text.list.delayHint }}
  </p>
  <div class="toolbar">
    <ElButton
      data-testid="redeliver-selected"
      :disabled="selected.size === 0 || locked"
      @click="redelivering = [...selected]"
      >{{ text.actions.redeliverSelected }}</ElButton
    >
    <span v-if="selected.size > 0">{{ text.list.selected(selected.size) }}</span>
  </div>
  <p v-if="loading && !data" class="hint">{{ text.loading }}</p>
  <template v-if="data">
    <p v-if="unsupported" class="warning" data-testid="unsupported">{{ text.list.unsupported }}</p>
    <template v-else-if="data.items.length === 0">
      <p v-if="data.has_more" class="warning" data-testid="continue-hint">
        {{ text.list.continueHint }}
      </p>
      <p v-else class="empty" data-testid="empty">{{ text.list.empty }}</p>
    </template>
    <div v-else class="table" tabindex="0" role="region" :aria-label="text.list.label">
      <table :aria-busy="loading">
        <thead>
          <tr>
            <td></td>
            <th scope="col">{{ text.message.id }}</th>
            <th scope="col">{{ text.message.deliverAt }}</th>
            <th scope="col">{{ text.message.status }}</th>
            <th scope="col">{{ text.message.sinkType }}</th>
            <th scope="col">{{ text.message.retryCount }}</th>
            <th scope="col">{{ text.message.lastError }}</th>
            <th scope="col">{{ text.message.businessTag }}</th>
            <th scope="col">{{ text.message.actions }}</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="message in data.items"
            :key="message.message_id"
            :data-testid="`message-${message.message_id}`"
          >
            <td>
              <input
                type="checkbox"
                :data-testid="`select-${message.message_id}`"
                :aria-label="text.list.select(message.message_id)"
                :disabled="message.status !== 'failed'"
                :checked="selected.has(message.message_id)"
                @change="select(message.message_id, ($event.target as HTMLInputElement).checked)"
              />
            </td>
            <td>
              <RouterLink
                class="id"
                data-testid="open"
                :to="{ name: 'message', params: { id: message.message_id } }"
                >{{ message.message_id }}</RouterLink
              >
            </td>
            <td><TimeText :value="message.deliver_at" /></td>
            <td>
              <StatusTag
                data-testid="status"
                :value="message.status"
                :labels="text.messageStatus"
              />
            </td>
            <td class="text">{{ message.sink_type }}</td>
            <td class="number">{{ message.retry_count }}</td>
            <td class="text">
              <div class="short" :title="message.last_error ?? undefined">
                {{ message.last_error ?? text.none }}
              </div>
            </td>
            <td class="text">
              <div class="short" :title="message.business_tag ?? undefined">
                {{ message.business_tag ?? text.none }}
              </div>
            </td>
            <td>
              <ElButton
                v-if="message.status === 'pending'"
                size="small"
                data-testid="cancel"
                :aria-label="text.actions.cancelOne(message.message_id)"
                :disabled="locked"
                @click="cancelling = message.message_id"
                >{{ text.actions.cancel }}</ElButton
              >
              <ElButton
                v-if="message.status === 'failed'"
                size="small"
                data-testid="redeliver"
                :aria-label="text.actions.redeliverOne(message.message_id)"
                :disabled="locked"
                @click="redeliver($event, message.message_id)"
                >{{ text.actions.redeliver }}</ElButton
              >
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </template>
  <div class="toolbar">
    <ElButton
      data-testid="page-previous"
      :disabled="loading || cursors.length === 0"
      @click="loadPage(cursors.slice(0, -1))"
      >{{ text.list.previous }}</ElButton
    >
    <span>{{ text.list.page(cursors.length + 1) }}</span>
    <ElButton
      data-testid="page-next"
      :disabled="loading || !data?.next_cursor"
      @click="data?.next_cursor && loadNext(data.next_cursor)"
      >{{ text.list.next }}</ElButton
    >
    <span v-if="loading && data" class="hint">{{ text.loading }}</span>
  </div>

  <ConfirmDialog
    v-if="cancelling !== undefined"
    :title="text.confirm.cancelTitle"
    :explanation="text.confirm.cancel(cancelling)"
    :action="text.confirm.cancelButton"
    @close="cancelling = undefined"
    @confirm="confirmCancel(cancelling)"
  />
  <ConfirmDialog
    v-if="redelivering"
    :title="text.confirm.redeliverTitle"
    :explanation="text.confirm.redeliver(text.messages(redelivering.length))"
    :action="text.confirm.redeliverButton"
    @close="redelivering = undefined"
    @confirm="confirmRedeliver(redelivering)"
  />
</template>
