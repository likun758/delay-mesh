<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElButton } from "element-plus";
import { ref } from "vue";
import { listTimeWheels } from "../api/admin";
import AutoRefresh from "../components/AutoRefresh.vue";
import QueryError from "../components/QueryError.vue";
import ShrinkDialog from "../components/ShrinkDialog.vue";
import StaleHint from "../components/StaleHint.vue";
import StatusTag from "../components/StatusTag.vue";
import { onSingleClick, runningOperation } from "../operations";
import { useQuery } from "../query";
import { text } from "../text";

const { data, problem, loading, load } = useQuery({ send: listTimeWheels });
const shrinking = ref(false);
void load();
</script>

<template>
  <h1>{{ text.timeWheels.title }}</h1>
  <div class="toolbar">
    <ElButton
      data-testid="shrink"
      :disabled="runningOperation !== undefined"
      @click="onSingleClick($event, () => (shrinking = true))"
      >{{ text.shrink.title }}</ElButton
    >
    <AutoRefresh :loading="loading" @refresh="load" />
  </div>
  <QueryError v-if="problem" :problem="problem" @retry="load" />
  <p v-if="loading && !data" class="hint">{{ text.loading }}</p>
  <template v-if="data">
    <StaleHint :state="data" />
    <p v-if="data.items.length === 0" class="empty" data-testid="empty">
      {{ text.timeWheels.empty }}
    </p>
    <div v-else class="table" tabindex="0" role="region" :aria-label="text.timeWheels.title">
      <table :aria-busy="loading">
        <thead>
          <tr>
            <th scope="col">{{ text.timeWheels.id }}</th>
            <th scope="col">{{ text.timeWheels.leader }}</th>
            <th scope="col">{{ text.timeWheels.follower }}</th>
            <th scope="col">{{ text.timeWheels.status }}</th>
            <th scope="col">{{ text.timeWheels.lifecycle }}</th>
            <th scope="col">{{ text.timeWheels.pending }}</th>
            <th scope="col">{{ text.timeWheels.inflight }}</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="wheel in data.items"
            :key="wheel.tw_id"
            :data-testid="`timewheel-${wheel.tw_id}`"
          >
            <td>{{ wheel.tw_id }}</td>
            <td class="text">{{ wheel.leader ?? text.none }}</td>
            <td class="text">{{ wheel.follower ?? text.none }}</td>
            <td>
              <StatusTag
                data-testid="status"
                :value="wheel.status"
                :labels="text.timeWheelStatus"
              />
            </td>
            <td>
              <StatusTag
                data-testid="lifecycle"
                :value="wheel.lifecycle"
                :labels="text.lifecycle"
              />
            </td>
            <td class="number" data-testid="pending">{{ wheel.pending ?? text.none }}</td>
            <td class="number" data-testid="inflight">{{ wheel.inflight ?? text.none }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </template>
  <ShrinkDialog v-if="shrinking" @close="shrinking = false" />
</template>
