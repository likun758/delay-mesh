// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
// Checks the files of the unpacked packages against section 4.2 of the spec.
// Arguments: <repository> <directory with the unpacked packages> <version> <forbidden text>...

import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative } from 'node:path';

const [, , repository, unpacked, version, ...forbidden] = process.argv;
const problems = [];
const check = (condition, problem) => condition || problems.push(problem);

function filesOf(directory) {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = join(directory, entry.name);
    return entry.isDirectory() ? filesOf(path) : [path];
  });
}
const text = (path) => readFileSync(path, 'utf8');
const unzip = (...options) => execFileSync('unzip', options, { maxBuffer: 1 << 30 });

// The server.
const server = join(unpacked, `delaymesh-server-${version}`);
const files = filesOf(server).map((file) => relative(server, file));
const jars = files.filter((file) => /^lib\/[^/]+\.jar$/.test(file)).map((file) => file.slice(4));
const others = files.filter((file) => !/^lib\/[^/]+\.jar$/.test(file)).sort();
const expected = ['LICENSE', 'NOTICE', 'THIRD-PARTY.txt', 'VERSION', 'bin/delaymesh', 'conf/application.yml'];
check(others.join() === expected.join(), `The server contains ${others}, not ${expected}`);
check(readdirSync(join(server, 'plugins')).length === 0, 'plugins is not empty');
for (const file of files) {
  const mode = statSync(join(server, file)).mode & 0o777;
  check(mode === (file === 'bin/delaymesh' ? 0o755 : 0o644), `${file} has the mode ${mode.toString(8)}`);
}
for (const name of ['LICENSE', 'NOTICE']) {
  check(text(join(server, name)) === text(join(repository, name)), `${name} is not that of the repository`);
}
for (const line of text(join(server, 'conf/application.yml')).split('\n')) {
  check(/^\s*(#.*)?$/.test(line), `conf/application.yml sets something: ${line}`);
}

const own = /^delaymesh-(.+)-/;
const modules = jars.filter((jar) => own.test(jar)).map((jar) => jar.slice(10, -version.length - 5)).sort();
for (const name of ['server', 'spi', 'common', 'api', 'sink-http', 'sink-kafka', 'storage-redis', 'cluster']) {
  check(modules.includes(name), `delaymesh-${name} is missing`);
}
check(!modules.includes('test-support'), 'delaymesh-test-support is included');
const unwanted = /(junit|mockito|testcontainers|archunit|assertj|hamcrest|byte-buddy|-test|testing|-sources|-javadoc|jedis|embedded|kafka_|kafka-server|zookeeper|javax\.annotation)/;
jars.filter((jar) => unwanted.test(jar)).forEach((jar) => problems.push(`${jar} must not be included`));

// SPDX identifiers. Several of one library in brackets are alternatives.
const allowed = [
  'Apache-2.0', 'MIT', 'MIT-0', 'BSD-2-Clause', 'BSD-3-Clause', 'ISC', '0BSD', 'CC0-1.0', 'Unlicense', 'EPL-1.0',
  'EPL-2.0', 'MPL-2.0',
];
const coordinates = (name) => {
  const match = /^(.*?)-(\d.*)\.jar$/.exec(name);
  return match ? [match[1], match[2]] : [name, ''];
};
function checkThirdParty(path, libraries) {
  const lines = text(path).split('\n');
  for (const [name, libraryVersion] of libraries) {
    const line = lines.find((l) => l.includes(name) && l.includes(libraryVersion));
    if (!line) {
      problems.push(`${relative(unpacked, path)} does not list ${name} ${libraryVersion}`);
      continue;
    }
    const licenses = [...line.matchAll(/\(([^()]*)\)/g)].map((match) => match[1].trim());
    check(licenses.some((license) => license.split(/ OR /).some((l) => allowed.includes(l))),
      `The license of ${name} is not allowed: ${line.trim()}`);
  }
}
const libraries = jars.filter((jar) => !own.test(jar)).map(coordinates);
check(libraries.length > 50, `Only ${libraries.length} libraries have been found`);
checkThirdParty(join(server, 'THIRD-PARTY.txt'), libraries);

function checkSbom(name, wanted) {
  const content = text(join(repository, 'target/dist', `${name}-${version}.cdx.json`));
  const sbom = JSON.parse(content);
  check(sbom.bomFormat === 'CycloneDX', `The SBOM of ${name} is not in the format CycloneDX`);
  check(!sbom.serialNumber && !sbom.metadata?.timestamp, `The SBOM of ${name} contains random parts`);
  for (const [library, libraryVersion] of wanted) {
    check(sbom.components.some((c) => (c.group && library.startsWith('@') ? `${c.group}/${c.name}` : c.name) === library
      && c.version === libraryVersion), `The SBOM of ${name} does not list ${library} ${libraryVersion}`);
  }
}
checkSbom('delaymesh-server', libraries);

// The console.
const web = join(unpacked, `delaymesh-admin-web-${version}`);
const webFiles = filesOf(web).map((file) => relative(web, file));
for (const file of ['index.html', 'config.js', 'nginx/default.conf', 'LICENSE', 'NOTICE', 'THIRD-PARTY.txt']) {
  check(webFiles.includes(file), `The console does not contain ${file}`);
}
for (const file of webFiles) {
  check(/^(assets\/[^/]+\.(js|css|woff2?|svg)|index\.html|config\.js|licenses\.txt|favicon\.(ico|svg)|nginx\/default\.conf|LICENSE|NOTICE|THIRD-PARTY\.txt)$/.test(file),
    `The console contains ${file}`);
}
// What Vite has put into the files. The lock file has more.
const packages = [...text(join(web, 'licenses.txt')).matchAll(/^## (\S+) - (\S+) \(/gm)].map((match) => [match[1], match[2]]);
check(packages.some(([name]) => name === '@vue/runtime-core'), `Only ${packages} have been found in licenses.txt`);
checkThirdParty(join(web, 'THIRD-PARTY.txt'), packages);
checkSbom('delaymesh-admin-web', packages);

// Neither the computer nor secrets. Jars are compressed, so their contents are read.
const secret = /-----BEGIN [A-Z ]*PRIVATE KEY-----|AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{36}/;
function search(name, content) {
  for (const word of forbidden.filter((w) => w.length > 3)) {
    check(!content.includes(word), `${name} contains ${word}`);
  }
}
for (const file of [...files.map((f) => join(server, f)), ...webFiles.map((f) => join(web, f))]) {
  const jar = file.endsWith('.jar');
  if (jar && !own.test(file.slice(file.lastIndexOf('/') + 1))) continue;
  const content = (jar ? unzip('-p', file) : readFileSync(file)).toString('latin1');
  search(relative(unpacked, file), content);
  check(!secret.test(content), `${relative(unpacked, file)} contains a secret`);
}
for (const name of ['delaymesh-server', 'delaymesh-admin-web']) {
  search(`The SBOM of ${name}`, text(join(repository, 'target/dist', `${name}-${version}.cdx.json`)));
}

problems.forEach((problem) => console.error(problem));
process.exit(problems.length ? 1 : 0);
