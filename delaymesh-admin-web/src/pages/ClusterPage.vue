<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { getCluster } from "../api/admin";
import AutoRefresh from "../components/AutoRefresh.vue";
import QueryError from "../components/QueryError.vue";
import StaleHint from "../components/StaleHint.vue";
import StatusTag from "../components/StatusTag.vue";
import TimeText from "../components/TimeText.vue";
import { useQuery } from "../query";
import { text } from "../text";

const { data, problem, loading, load } = useQuery({ send: getCluster });
void load();
</script>

<template>
  <h1>{{ text.cluster.title }}</h1>
  <div class="toolbar">
    <AutoRefresh :loading="loading" @refresh="load" />
  </div>
  <QueryError v-if="problem" :problem="problem" @retry="load" />
  <p v-if="loading && !data" class="hint">{{ text.loading }}</p>
  <template v-if="data">
    <StaleHint :state="data" />
    <p>
      {{ text.cluster.controller }}
      <strong data-testid="controller">{{ data.controller ?? text.none }}</strong>
    </p>
    <p v-if="data.nodes.length === 0" class="empty" data-testid="empty">{{ text.cluster.empty }}</p>
    <div v-else class="table" tabindex="0" role="region" :aria-label="text.cluster.title">
      <table :aria-busy="loading">
        <thead>
          <tr>
            <th scope="col">{{ text.cluster.node }}</th>
            <th scope="col">{{ text.cluster.host }}</th>
            <th scope="col">{{ text.cluster.status }}</th>
            <th scope="col">{{ text.cluster.startedAt }}</th>
            <th scope="col">{{ text.cluster.leaders }}</th>
            <th scope="col">{{ text.cluster.followers }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="node in data.nodes" :key="node.node_id" :data-testid="`node-${node.node_id}`">
            <td class="text">{{ node.node_id }}</td>
            <td class="text">{{ node.host }}</td>
            <td>
              <StatusTag data-testid="status" :value="node.status" :labels="text.nodeStatus" />
            </td>
            <td><TimeText :value="node.started_at" /></td>
            <td class="number">{{ node.leaders }}</td>
            <td class="number">{{ node.followers }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </template>
</template>
