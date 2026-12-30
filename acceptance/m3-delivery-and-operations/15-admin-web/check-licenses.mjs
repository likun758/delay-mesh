// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
// Checks that the console only uses the libraries of its spec, with licenses that the CI accepts.

import { readFileSync } from "node:fs";

const [packageFile, lockFile] = process.argv.slice(2).map((file) => JSON.parse(readFileSync(file, "utf8")));
const libraries = new Set([
  "vue", "vue-router", "element-plus", "openapi-fetch",
  "vite", "@vitejs/plugin-vue", "typescript", "vue-tsc", "openapi-typescript",
  "oxlint", "prettier", "vitest", "happy-dom", "@playwright/test", "@axe-core/playwright", "@types/node",
]);
// The same list as in .github/workflows/ci.yml.
const licenses = new Set([
  "Apache-2.0", "MIT", "MIT-0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "0BSD", "CC0-1.0", "Unlicense",
  "EPL-1.0", "EPL-2.0", "MPL-2.0",
]);
const problems = [];
for (const name of Object.keys({ ...packageFile.dependencies, ...packageFile.devDependencies })) {
  if (!libraries.has(name)) problems.push(`${name} is not listed in the spec`);
}
for (const [path, entry] of Object.entries(lockFile.packages)) {
  if (path === "") continue;
  const choices = (entry.license ?? "unknown").replace(/[()]/g, "").split(" OR ");
  if (!choices.some((license) => licenses.has(license))) problems.push(`${path}: ${entry.license}`);
  if (!entry.resolved?.startsWith("https://registry.npmjs.org/") || !entry.integrity) {
    problems.push(`${path}: not from the npm registry, or without a checksum`);
  }
}
for (const problem of problems) console.error(problem);
process.exit(problems.length === 0 ? 0 : 1);
