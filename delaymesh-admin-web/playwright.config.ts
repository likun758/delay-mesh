// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import { defineConfig } from "@playwright/test";

const ADDRESS = "http://127.0.0.1:41815";

/** Operates the built console in the Chrome of this computer. No browser is downloaded. */
export default defineConfig({
  testDir: "e2e",
  outputDir: "test-results",
  fullyParallel: true,
  forbidOnly: true,
  reporter: "list",
  use: {
    baseURL: ADDRESS,
    channel: "chrome",
    locale: "en-US",
    timezoneId: "Asia/Shanghai",
    viewport: { width: 1400, height: 900 },
  },
  webServer: {
    command: "npm run build && npx vite preview --host 127.0.0.1 --port 41815 --strictPort",
    url: ADDRESS,
  },
});
