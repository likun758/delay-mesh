// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
//   docs.mjs check <repository>                  checks docs/deploy
//   docs.mjs commands <repository> <name>        prints the commands of docs/deploy/<name>.md

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';

const [, , mode, repository, name] = process.argv;
const directory = join(repository, 'docs/deploy');
const blocks = (text) => [...text.matchAll(/^```(\S*)\n([\s\S]*?)^```$/gm)].map((match) => ({ language: match[1], text: match[2] }));

if (mode === 'commands') {
  process.stdout.write(blocks(readFileSync(join(directory, `${name}.md`), 'utf8'))
    .filter((block) => block.language === 'bash').map((block) => block.text).join('\n'));
  process.exit(0);
}

const problems = [];
const check = (condition, problem) => condition || problems.push(problem);
const names = ['README', 'quick-start', 'host', 'kubernetes', 'configuration', 'requirements', 'operations', 'security'];
const files = readdirSync(directory).filter((file) => file.endsWith('.md')).sort();
const expected = names.flatMap((n) => [`${n}.md`, `${n}.zh-CN.md`]).sort();
check(files.join() === expected.join(), `docs/deploy contains ${files}, not ${expected}`);

const design = readFileSync(join(repository, 'docs/init/03-technical-design.md'), 'utf8')
  .split('### 14.3 ')[1].split('### 14.4 ')[0];
// Name -> default. A row can have several names.
const settingsOf = (text) => new Map(text.split('\n').filter((line) => /^\| `[A-Z]+_/.test(line)).flatMap((line) => {
  const [names, value] = line.split('|').slice(1, 3).map((cell) => cell.trim());
  return [...names.matchAll(/`([A-Z_]+)`/g)].map((match) => [match[1], value.replaceAll('`', '').replaceAll(',', '')]);
}));
const words = { 空: 'empty', 必填: 'required', 主机名: 'host name' };
const settings = new Map([...settingsOf(design)].map(([n, v]) => [n, words[v] ?? v]));
check(settings.size > 25, `Only ${settings.size} settings have been found in the technical design`);

const secret = ['DELAYMESH_API_TOKENS', 'DELAYMESH_ADMIN_TOKENS', 'DELAYMESH_ETCD_PASSWORD', 'DELAYMESH_REDIS_PASSWORD', 'DELAYMESH_SINK_SIGNING_KEY'];
function compare(where, actual, translate) {
  for (const [n, value] of settings) {
    if (!actual.has(n)) problems.push(`${where} does not have ${n}`);
    else check(translate(actual.get(n)) === value, `${where} has the default ${actual.get(n)} for ${n}, not ${value}`);
  }
  for (const n of actual.keys()) check(settings.has(n), `${where} has ${n}, which does not exist`);
}
if (files.includes('configuration.md') && files.includes('configuration.zh-CN.md')) {
  const english = readFileSync(join(directory, 'configuration.md'), 'utf8');
  compare('configuration.md', settingsOf(english), (v) => ['empty', 'required', 'host name'].includes(v.toLowerCase()) ? v.toLowerCase() : v);
  compare('configuration.zh-CN.md', settingsOf(readFileSync(join(directory, 'configuration.zh-CN.md'), 'utf8')), (v) => words[v] ?? v);
  for (const n of secret) {
    check(english.split('\n').some((line) => line.includes(`\`${n}\``) && /secret/i.test(line)), `configuration.md does not say that ${n} is a secret`);
  }
}
const example = readFileSync(join(repository, 'build/package/application.yml'), 'utf8').split('\n')
  .map((line) => /^# ?([A-Z][A-Z_]+): *(.*)$/.exec(line)).filter(Boolean);
for (const [, n, value] of example) {
  const wanted = settings.get(n);
  if (['required', 'host name'].includes(wanted)) continue;
  const actual = value.replace(/\s+#.*$/, '').replace(/^(["'])(.*)\1$/, '$2');
  check(wanted === (actual || 'empty'), `application.yml has the default ${actual} for ${n}, not ${wanted}`);
}

// Every name that is used anywhere has to exist.
const known = (n) => settings.has(n) || n === 'DELAYMESH_IMAGE' || /^DELAYMESH_SINK_(?!HTTP|KAFKA|SIGNING)/.test(n);
const used = (file) => {
  for (const [n] of readFileSync(file, 'utf8').matchAll(/\b(DELAYMESH|OTEL)_[A-Z_]*[A-Z]\b/g)) {
    check(known(n), `${file} uses ${n}, which does not exist`);
  }
};
const all = (path) => readdirSync(path, { withFileTypes: true })
  .flatMap((entry) => entry.isDirectory() ? all(join(path, entry.name)) : [join(path, entry.name)]);
[...all(directory), ...all(join(repository, 'deploy')), join(repository, 'docker-compose.yml'), join(repository, 'Dockerfile')].forEach(used);

// Both languages have the same commands and links.
const links = (text) => [...text.replace(/^```[\s\S]*?^```$/gm, '').matchAll(/\]\(([^)\s]+)\)/g)].map((match) => match[1]);
for (const n of names) {
  const paths = [join(directory, `${n}.md`), join(directory, `${n}.zh-CN.md`)];
  if (!paths.every(existsSync)) continue;
  const [english, chinese] = paths.map((path) => readFileSync(path, 'utf8'));
  check(JSON.stringify(blocks(english)) === JSON.stringify(blocks(chinese)), `The code of ${n}.md and ${n}.zh-CN.md differs`);
  const plain = (text) => links(text).filter((l) => !l.startsWith('#')).map((l) => l.replace('.zh-CN.md', '.md').replace(/#.*/, ''))
    .filter((l) => l !== `${n}.md`).sort().join();
  check(plain(english) === plain(chinese), `The links of ${n}.md and ${n}.zh-CN.md differ`);
  for (const [path, text] of [[paths[0], english], [paths[1], chinese]]) {
    for (const link of links(text).filter((l) => !/^(https?:|#)/.test(l))) {
      check(existsSync(resolve(dirname(path), link.replace(/#.*/, ''))), `${path} links to ${link}, which does not exist`);
    }
    check(!/\p{Script=Han}/u.test(path.endsWith('zh-CN.md') ? '' : text.replaceAll('简体中文', '')), `${path} is not in English`);
  }
}
problems.forEach((problem) => console.error(problem));
process.exit(problems.length ? 1 : 0);
