// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { createRouter, createWebHashHistory } from "vue-router";
import ClusterPage from "./pages/ClusterPage.vue";
import MessageListPage from "./pages/MessageListPage.vue";
import MessagePage from "./pages/MessagePage.vue";
import TimeWheelsPage from "./pages/TimeWheelsPage.vue";

/** The pages are behind the #, so that a server for static files is enough. */
export const router = createRouter({
  history: createWebHashHistory(),
  routes: [
    {
      path: "/messages",
      name: "messages",
      component: MessageListPage,
      props: (route) => ({ query: route.query }),
    },
    { path: "/messages/:id", name: "message", component: MessagePage, props: true },
    { path: "/timewheels", name: "timewheels", component: TimeWheelsPage },
    { path: "/cluster", name: "cluster", component: ClusterPage },
    { path: "/:other(.*)*", redirect: "/messages" },
  ],
});
