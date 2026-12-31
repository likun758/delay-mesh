// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
//   check-dist.mjs <directory> <version>
//
// Checks the packages in a directory: the checksums, and that each package contains exactly the
// files that belong there.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";

const [directory, version] = process.argv.slice(2);
const server = `delaymesh-server-${version}`;
const web = `delaymesh-admin-web-${version}`;
const problems = [];

function read(file) {
  try {
    return readFileSync(join(directory, file));
  } catch (e) {
    console.error(`ERROR: ${file} cannot be read: ${e.code}`);
    process.exit(1);
  }
}

function compare(what, actual, expected) {
  const missing = expected.filter((entry) => !actual.includes(entry));
  const surplus = actual.filter((entry) => !expected.includes(entry));
  if (missing.length) problems.push(`${what} lacks ${missing.join(", ")}`);
  if (surplus.length) problems.push(`${what} must not contain ${surplus.join(", ")}`);
  if (new Set(actual).size !== actual.length) problems.push(`${what} contains something twice`);
}

/** Returns the entries as "<mode> <path>". The path of a directory ends with a slash. */
function entriesOf(archive) {
  const content = gunzipSync(read(archive));
  const entries = [];
  for (let offset = 0; offset + 512 <= content.length && content[offset] !== 0;) {
    const field = (start, length) =>
      content.toString("utf8", offset + start, offset + start + length).replace(/\0.*$/s, "");
    const number = (start, length) => parseInt(field(start, length), 8);
    const prefix = field(345, 155);
    const path = (prefix && `${prefix}/`) + field(0, 100);
    const type = field(156, 1) || "0";
    if (!["0", "5"].includes(type)) {
      problems.push(`${archive} contains ${path}, which is neither a file nor a directory`);
    }
    if (number(108, 8) !== 0 || number(116, 8) !== 0) {
      problems.push(`${path} does not belong to root`);
    }
    entries.push(`${(number(100, 8) & 0o7777).toString(8)} ${path}`);
    offset += 512 + Math.ceil(number(124, 12) / 512) * 512;
  }
  return entries;
}

const files = [`${web}.cdx.json`, `${web}.tgz`, `${server}.cdx.json`, `${server}.tgz`];
const sums = read("SHA256SUMS").toString().trimEnd().split("\n");
const expectedSums = files.map(
  (file) => `${createHash("sha256").update(read(file)).digest("hex")}  ${file}`,
);
compare("SHA256SUMS", sums, expectedSums);

const sbom = JSON.parse(read(`${server}.cdx.json`));
const jars = [sbom.metadata.component, ...sbom.components].map(
  (component) => `lib/${component.name}-${component.version}.jar`,
);
compare(
  `${server}.tgz`,
  entriesOf(`${server}.tgz`),
  [
    ...["", "bin/", "conf/", "lib/", "plugins/", "bin/delaymesh"].map((path) => ["755", path]),
    ...["conf/application.yml", "LICENSE", "NOTICE", "THIRD-PARTY.txt", "VERSION", ...jars].map(
      (path) => ["644", path],
    ),
  ].map(([mode, path]) => `${mode} ${server}/${path}`),
);

// The names of the assets contain a hash of their content.
const webEntries = entriesOf(`${web}.tgz`);
const assetDirectory = `644 ${web}/assets/`;
const isAsset = (entry) =>
  entry.startsWith(assetDirectory) &&
  /^[\w.-]+\.(js|css|woff2?|svg)$/.test(entry.slice(assetDirectory.length));
const assets = webEntries.filter(isAsset);
for (const type of [".js", ".css"]) {
  if (!assets.some((asset) => asset.endsWith(type)))
    problems.push(`${web}.tgz has no ${type} file`);
}
compare(
  `${web}.tgz`,
  webEntries,
  [
    ...["", "assets/", "nginx/"].map((path) => ["755", path]),
    ...[
      "index.html",
      "config.js",
      "licenses.txt",
      "nginx/default.conf",
      "LICENSE",
      "NOTICE",
      "THIRD-PARTY.txt",
    ].map((path) => ["644", path]),
  ]
    .map(([mode, path]) => `${mode} ${web}/${path}`)
    .concat(assets),
);

problems.forEach((problem) => console.error(`ERROR: ${problem}`));
process.exit(problems.length ? 1 : 0);
