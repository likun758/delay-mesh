// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
// report.mjs <surefire reports> <VERSION of the package> <result of the documents> <commit>

import { execFileSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { cpus, platform, release, totalmem } from 'node:os';
import { join } from 'node:path';

const [, , directory, version, documents, commit] = process.argv;
// How often each scenario has to run.
const wanted = new Map([
  ['ac01', 1], ['ac02AR', 1], ['ac02AnA', 1], ['ac03', 3], ['ac04', 3], ['ac05', 3], ['ac06', 3], ['ac07WaitsForRedis', 3],
  ['ac07DoesNotNeedEtcd', 3], ['ac09', 1], ['ac10R', 1], ['ac10Z', 1], ['ac12', 3], ['ac13', 3], ['theReceiver', 1], ['thePlugin', 1],
]);
const results = [];
for (const file of existsSync(directory) ? readdirSync(directory).filter((name) => name.endsWith('.xml')) : []) {
  for (const [, attributes, content = ''] of readFileSync(join(directory, file), 'utf8')
    .matchAll(/<testcase ([^>]*?)(?:\/>|>([\s\S]*?)<\/testcase>)/g)) {
    const [name, seconds] = ['name', 'time'].map((key) => new RegExp(`\\b${key}="([^"]*)"`).exec(attributes)?.[1]);
    results.push({ name, seconds, result: /<(failure|error)\b/.test(content) ? 'failed' : /<skipped\b/.test(content) ? 'skipped' : 'passed' });
  }
}
const docker = execFileSync('docker', ['info', '--format', 'Docker {{.ServerVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes, {{.Architecture}}']).toString().trim();
const lines = [
  '# Acceptance of 1.0', '', `Finished at ${new Date().toISOString()}.`, '',
  `Commit of the tests: ${commit}`, '', 'Package:', '', '```text', readFileSync(version, 'utf8').trim(), '```', '',
  `- Computer: ${platform()} ${release()}, ${cpus()[0]?.model}, ${cpus().length} CPUs, ${totalmem()} bytes`,
  `- ${docker}`, `- Node.js ${process.version}`, '',
  '| Scenario | Run | Result | Seconds |', '|---|---|---|---|',
];
let complete = documents === 'passed';
for (const [prefix, times] of wanted) {
  const runs = results.filter(({ name }) => name.startsWith(prefix));
  runs.forEach(({ name, result, seconds }, i) => lines.push(`| ${name.replace(/[({].*/, '')} | ${i + 1} of ${times} | ${result} | ${seconds} |`));
  if (runs.length !== times) lines.push(`| ${prefix} | ${runs.length} of ${times} | not complete | |`);
  complete &&= runs.length === times && runs.every(({ result }) => result === 'passed');
}
lines.push(`| Commands in docs/guide and docs/runbooks | | ${documents} | |`, '', complete ? '**Everything has passed.**' : '**Not everything has passed.**');
console.log(lines.join('\n'));
