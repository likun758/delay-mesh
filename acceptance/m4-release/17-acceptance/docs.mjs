// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
//   docs.mjs check <repository> <openapi.json>       checks docs/guide and docs/runbooks
//   docs.mjs commands <repository> <document> [n]    prints the bash commands of a document, or only
//                                                    those of its nth section
//   docs.mjs files <repository> <directory>          writes the receiver and the plugin of the guide

import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve, sep } from 'node:path';

const [, , mode, repository, argument, section] = process.argv;
const read = (...path) => readFileSync(join(repository, ...path), 'utf8');
const blocks = (text) => [...text.matchAll(/^```(\S*)\n([\s\S]*?)^```$/gm)].map((match) => ({ language: match[1], text: match[2] }));
const withoutCode = (text) => text.replace(/^```[\s\S]*?^```$/gm, '');
// The sections of the second level. The text before the first of them is not a section.
const sections = (text) => {
  const parts = [];
  let code = false;
  for (const line of text.split('\n')) {
    if (line.startsWith('```')) code = !code;
    if (!code && line.startsWith('## ')) parts.push({ title: line.slice(3).trim(), text: '' });
    else if (parts.length) parts.at(-1).text += `${line}\n`;
  }
  return parts;
};

if (mode === 'commands') {
  const text = read('docs', `${argument}.md`);
  const part = section ? sections(text)[section - 1].text : text;
  process.stdout.write(blocks(part).filter((block) => block.language === 'bash').map((block) => block.text).join('\n'));
  process.exit(0);
}

if (mode === 'files') {
  const receivers = blocks(read('docs/guide/receiving.md')).filter((block) => block.language === 'js');
  if (receivers.length !== 1) throw new Error(`receiving.md has ${receivers.length} blocks with js, not 1`);
  mkdirSync(argument, { recursive: true });
  writeFileSync(join(argument, 'receiver.mjs'), receivers[0].text);
  let count = 0;
  for (const { text } of blocks(read('docs/guide/plugins.md'))) {
    const path = /^(?:\/\/|#) (src\/main\/(?:java|resources)\/\S+)\n/.exec(text)?.[1];
    if (!path) continue;
    const file = resolve(argument, 'plugin', path);
    if (!file.startsWith(resolve(argument, 'plugin') + sep)) throw new Error(`${path} is outside of the plugin`);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, text);
    count++;
  }
  if (count < 2) throw new Error(`plugins.md has only ${count} files with a path in the first line`);
  process.exit(0);
}

const problems = [];
const check = (condition, problem) => condition || problems.push(problem);
const runbooks = ['redis-unavailable', 'etcd-unavailable', 'delivery-backlog', 'leader-changes', 'many-failures', 'scaling'];
const documents = {
  guide: ['README', 'api', 'idempotency', 'receiving', 'sinks', 'plugins', 'faq'],
  runbooks: ['README', ...runbooks],
};
const titles = {
  '.md': ['Symptoms and alerts', 'Impact', 'How to confirm', 'What to do', 'How to confirm the recovery', 'Prevention'],
  '.zh-CN.md': ['现象和告警', '影响', '怎样确认', '处理步骤', '怎样确认已经恢复', '预防'],
};

const openapi = JSON.parse(readFileSync(argument, 'utf8'));
const design = read('docs/init/03-technical-design.md');
const errors = [...read('delaymesh-common/src/main/java/com/delaymesh/common/ErrorCode.java').matchAll(/^ {4}([A-Z_]+)\b/gm)].map((m) => m[1]);
const settings = new Set([...design.split('### 14.3 ')[1].split('### 14.4 ')[0].matchAll(/`([A-Z]+_[A-Z_]+)`/g)].map((m) => m[1]));
const metrics = new Set([...design.matchAll(/\bdelaymesh_[a-z_]+/g)].map((m) => m[0]));
const alerts = [...read('observability/prometheus/alerts.yml').matchAll(/alert: (\w+)/g)].map((m) => m[1]);
check(errors.length > 10 && settings.size > 25 && metrics.size > 15 && alerts.length > 5, 'The names to compare with have not been found');
const variables = new Set(['DELAYMESH_URL', 'DELAYMESH_ADMIN_URL', 'DELAYMESH_TOKEN', 'DELAYMESH_ADMIN_TOKEN', 'DELAYMESH_SINK_EXAMPLE_DIRECTORY']);

function resolveSchema(schema) {
  return schema.$ref ? resolveSchema(openapi.components.schemas[schema.$ref.split('/').pop()]) : schema;
}
// Only what the specification uses. A property that it does not know is a mistake in an example.
function matches(value, reference) {
  const schema = resolveSchema(reference);
  for (const all of schema.allOf ?? []) if (!matches(value, all)) return false;
  for (const any of [schema.oneOf, schema.anyOf]) if (any && !any.some((one) => matches(value, one))) return false;
  if (value === null) return schema.nullable === true || [schema.type].flat().includes('null');
  if (schema.enum && !schema.enum.includes(value)) return false;
  const type = Array.isArray(value) ? 'array' : Number.isInteger(value) ? 'integer' : typeof value;
  if (schema.type && ![schema.type].flat().some((t) => t === type || (t === 'number' && type === 'integer'))) return false;
  if (type === 'array') return !schema.items || value.every((item) => matches(item, schema.items));
  if (type !== 'object' || !schema.properties) return true;
  return (schema.required ?? []).every((n) => n in value) &&
    Object.entries(value).every(([n, v]) => schema.properties[n]
      ? matches(v, schema.properties[n])
      : typeof schema.additionalProperties === 'object' && matches(v, schema.additionalProperties));
}

function checkNames(path, text) {
  for (const [n] of text.matchAll(/\b(DELAYMESH|OTEL)_[A-Z_]*[A-Z]\b/g)) {
    check(settings.has(n) || variables.has(n) || n === 'DELAYMESH_IMAGE', `${path} uses the setting ${n}, which does not exist`);
  }
  for (const [n] of text.matchAll(/\bdelaymesh_[a-z_]*[a-z]\b/g)) {
    check(metrics.has(n) || metrics.has(n.replace(/_(bucket|sum|count)$/, '')), `${path} uses the metric ${n}, which does not exist`);
  }
  for (const [n] of text.matchAll(/\bDelayMesh(?=[A-Z][a-z]+[A-Z])\w+/g)) check(alerts.includes(n), `${path} names the alert ${n}, which does not exist`);
  // Error codes are written as code and are not followed by an equals sign.
  for (const [, n] of withoutCode(text).matchAll(/`([A-Z]+(?:_[A-Z]+)+)`/g)) {
    check(errors.includes(n) || settings.has(n) || variables.has(n) || /^(SIGNING_KEY|JAVA_OPTS|JAVA_HOME)$/.test(n), `${path} uses ${n}, which is neither an error code nor a setting`);
  }
  for (const { text: json } of blocks(text).filter((block) => block.language === 'json')) {
    let value;
    try {
      value = JSON.parse(json);
    } catch (e) {
      check(false, `${path} has an example that is not JSON: ${e.message}`);
      continue;
    }
    check(Object.values(openapi.components.schemas).some((schema) => resolveSchema(schema).type === 'object' && resolveSchema(schema).properties && matches(value, schema)),
      `${path} has an example that does not fit any schema of the API: ${json.slice(0, 80)}`);
  }
}

const links = (text) => [...withoutCode(text).matchAll(/\]\(([^)\s]+)\)/g)].map((match) => match[1]);
// As GitHub does it.
const anchors = (text) => [...withoutCode(text).matchAll(/^#+ (.*)$/gm)]
  .map((m) => m[1].trim().toLowerCase().replace(/[^\p{L}\p{N}\s_-]/gu, '').replace(/\s/g, '-'));

for (const [folder, names] of Object.entries(documents)) {
  const directory = join(repository, 'docs', folder);
  if (!existsSync(directory)) {
    check(false, `docs/${folder} is missing`);
    continue;
  }
  const files = readdirSync(directory).sort();
  const expected = names.flatMap((n) => [`${n}.md`, `${n}.zh-CN.md`]).sort();
  check(files.join() === expected.join(), `docs/${folder} contains ${files}, not ${expected}`);
  for (const n of names) {
    const paths = [`${n}.md`, `${n}.zh-CN.md`];
    if (!paths.every((path) => existsSync(join(directory, path)))) continue;
    const [english, chinese] = paths.map((path) => read('docs', folder, path));
    check(JSON.stringify(blocks(english)) === JSON.stringify(blocks(chinese)), `The code of ${folder}/${n} differs between the languages`);
    check(sections(english).length === sections(chinese).length, `${folder}/${n} has other sections in Chinese`);
    const plain = (text) => links(text).filter((l) => !l.startsWith('#')).map((l) => l.replace('.zh-CN.md', '.md').replace(/#.*/, ''))
      .filter((l) => l !== `${n}.md`).sort().join();
    check(plain(english) === plain(chinese), `The links of ${folder}/${n} differ between the languages`);
    check(!/\p{Script=Han}/u.test(english.replaceAll('简体中文', '')), `${folder}/${n}.md is not in English`);
    check((withoutCode(chinese).match(/\p{Script=Han}/gu) ?? []).length > 100, `${folder}/${n}.zh-CN.md is not in Chinese`);
    for (const [path, text] of [[paths[0], english], [paths[1], chinese]]) {
      const where = `${folder}/${path}`;
      checkNames(where, text);
      check(!/^```\s*$[\s\S]*?^```$/m.test(text.replace(/^```\S+\n[\s\S]*?^```$/gm, '')), `${where} has code without a language`);
      const languages = ['bash', 'console', 'java', 'js', 'json', 'properties', 'promql', 'text', 'xml', 'yaml'];
      for (const { language } of blocks(text)) check(languages.includes(language), `${where} has a block with ${language}, not one of ${languages}`);
      // Neither the comparison nor the execution would find a block that is marked in another way.
      let inside = false;
      for (const line of text.split('\n').filter((l) => /`{3}|~{3}/.test(l))) {
        check(inside ? line === '```' : /^```[a-z]+$/.test(line), `${where} has a block of code that begins or ends with "${line}"`);
        inside = !inside;
      }
      check(!inside, `${where} has a block of code without an end`);
      check(!blocks(text).some((b) => b.language === 'bash' && /\b(docker|kubectl|systemctl)\b/.test(b.text)), `${where} has commands for one way to deploy that are marked with bash`);
      if (n === 'README') check(!blocks(text).some((b) => b.language === 'bash'), `${where} has commands with bash, but nothing runs them`);
      check(!/^\$ /m.test(blocks(text).map((b) => b.text).join('\n')), `The commands in ${where} start with a prompt`);
      for (const link of links(text).filter((l) => !/^https?:/.test(l))) {
        const [file, anchor] = link.split('#');
        const target = file ? resolve(directory, file) : join(directory, path);
        if (!existsSync(target)) check(false, `${where} links to ${link}, which does not exist`);
        else if (anchor && target.endsWith('.md')) check(anchors(readFileSync(target, 'utf8')).includes(decodeURIComponent(anchor)), `${where} links to ${link}, but there is no such heading`);
      }
      if (folder === 'runbooks' && n !== 'README') {
        const wanted = titles[path.replace(n, '')];
        const actual = sections(text);
        check(actual.map((s) => s.title).join() === wanted.join(), `${where} has the headings ${actual.map((s) => s.title)}, not ${wanted}`);
        actual.forEach((s, i) => check(n === 'scaling' || [2, 3, 4].includes(i) || !blocks(s.text).some((b) => b.language === 'bash'),
          `Section ${i + 1} of ${where} has commands with bash, but nothing runs them`));
        check(text.split(/^## /m)[0].match(/^```bash/m) === null, `${where} has commands with bash before its first section`);
        const needed = n === 'scaling' ? [] : [3, 4, 5];
        for (const i of needed) check(actual[i - 1] && blocks(actual[i - 1].text).some((b) => b.language === 'bash'), `Section ${i} of ${where} has no commands`);
      }
    }
  }
}

const text = (path) => existsSync(join(repository, path)) ? read(path) : '';
for (const suffix of ['.md', '.zh-CN.md']) {
  const index = text(`docs/runbooks/README${suffix}`);
  for (const n of runbooks) check(index.includes(`](${n}${suffix})`), `runbooks/README${suffix} has no link to ${n}`);
  for (const alert of alerts) {
    // The row or paragraph of the alert has to say which one helps.
    const line = index.split('\n').find((l) => l.includes(alert)) ?? '';
    const target = /\]\(([a-z-]+)(?:\.zh-CN)?\.md/.exec(line)?.[1];
    check(runbooks.includes(target), `runbooks/README${suffix} does not say which runbook belongs to ${alert}`);
    if (runbooks.includes(target)) {
      check(sections(text(`docs/runbooks/${target}${suffix}`))[0]?.text.includes(alert), `runbooks/${target}${suffix} does not mention its alert ${alert}`);
    }
  }
  const api = text(`docs/guide/api${suffix}`);
  for (const n of errors) check(api.includes(`\`${n}\``), `guide/api${suffix} does not explain ${n}`);
  const once = suffix === '.md' ? /at least once/i : /至少一次/;
  for (const path of [`docs/guide/api${suffix}`, `docs/deploy/quick-start${suffix}`]) {
    const all = text(path);
    const first = all.split(/^## /m).slice(0, 2).join('');
    check(once.test(first), `${path} does not say at its beginning that messages are delivered at least once`);
  }
  const home = text(`README${suffix}`);
  for (const folder of ['guide', 'runbooks']) check(home.includes(`docs/${folder}/README${suffix}`), `README${suffix} has no link to docs/${folder}/README${suffix}`);
}
problems.forEach((problem) => console.error(problem));
process.exit(problems.length ? 1 : 0);
