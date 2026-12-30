// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

import vue from "@vitejs/plugin-vue";
import { defineConfig } from "vitest/config";

/** The policy of nginx/default.conf, so that the browser tests notice what it does not allow. */
const CONTENT_SECURITY_POLICY = [
  "default-src 'none'",
  "script-src 'self'",
  "style-src 'self' 'unsafe-inline'",
  "img-src 'self' data:",
  "font-src 'self'",
  "connect-src 'self'",
  "base-uri 'none'",
  "form-action 'none'",
  "frame-ancestors 'none'",
].join("; ");

export default defineConfig({
  // All addresses are relative, so that the files can be served below any path.
  base: "./",
  // Unknown paths are not found, as on a server for static files.
  appType: "mpa",
  plugins: [vue()],
  build: {
    // The licenses of the libraries that become part of the files.
    license: { fileName: "licenses.txt" },
  },
  server: {
    proxy: { "/admin/v1": process.env.DELAYMESH_ADMIN_URL ?? "http://127.0.0.1:8081" },
  },
  preview: {
    headers: { "Content-Security-Policy": CONTENT_SECURITY_POLICY },
  },
  test: {
    environment: "happy-dom",
    include: ["src/**/*.test.ts"],
    env: { TZ: "America/New_York" },
  },
});
