<!--
  Copyright The DelayMesh Authors
  SPDX-License-Identifier: Apache-2.0
-->
<script setup lang="ts">
import { ElConfigProvider } from "element-plus";
import en from "element-plus/es/locale/lang/en";
import zhCn from "element-plus/es/locale/lang/zh-cn";
import { computed } from "vue";
import { RouterLink, RouterView, useRoute } from "vue-router";
import NoticeBar from "./components/NoticeBar.vue";
import TokenDialog from "./components/TokenDialog.vue";
import { language, text } from "./text";
import { tokenRequired } from "./token";

const route = useRoute();
const onMessages = computed(() => route.name === "messages" || route.name === "message");
</script>

<template>
  <ElConfigProvider :locale="language === 'en' ? en : zhCn">
    <header class="header">
      <span class="brand">{{ text.title }}</span>
      <nav :aria-label="text.navigation.label">
        <RouterLink
          to="/messages"
          data-testid="nav-messages"
          :class="{ current: onMessages }"
          :aria-current="onMessages ? 'page' : undefined"
          >{{ text.navigation.messages }}</RouterLink
        >
        <RouterLink to="/timewheels" data-testid="nav-timewheels" active-class="current">{{
          text.navigation.timeWheels
        }}</RouterLink>
        <RouterLink to="/cluster" data-testid="nav-cluster" active-class="current">{{
          text.navigation.cluster
        }}</RouterLink>
      </nav>
    </header>
    <main>
      <NoticeBar />
      <!-- Another message gets a page of its own, which knows nothing about the one before. -->
      <RouterView v-slot="{ Component, route: shown }">
        <component :is="Component" :key="shown.path" />
      </RouterView>
    </main>
    <TokenDialog v-if="tokenRequired" />
  </ElConfigProvider>
</template>
