// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import "element-plus/es/components/base/style/css";
import "element-plus/es/components/button/style/css";
import "element-plus/es/components/dialog/style/css";
import "element-plus/es/components/input/style/css";
import "element-plus/es/components/option/style/css";
import "element-plus/es/components/select/style/css";
import "element-plus/es/components/switch/style/css";
import "./styles.css";
import { createApp } from "vue";
import App from "./App.vue";
import { router } from "./router";
import { language } from "./text";

document.documentElement.lang = language;
createApp(App).use(router).mount("#app");
