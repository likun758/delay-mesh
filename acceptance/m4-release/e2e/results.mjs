// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
//
// results.mjs <directory> <version> <commit>: checks performance.json and trials.json, whose format
// is in docs/specs/m4-release/README.md, sections 5 and 6.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const [, , directory, version, commit] = process.argv;
const problems = [];
const check = (condition, problem) => {
  if (!condition) problems.push(problem);
  return condition;
};
const read = (name) => {
  try {
    return JSON.parse(readFileSync(join(directory, name), 'utf8'));
  } catch (e) {
    problems.push(`${name}: ${e.message}`);
    return null;
  }
};
const text = (value) => typeof value === 'string' && value.trim() !== '' && value.trim() !== '...';
const least = (where, value, limit) => check(typeof value === 'number' && value >= limit, `${where} is ${value}, not at least ${limit}`);
const most = (where, value, limit) => check(typeof value === 'number' && value >= 0 && value <= limit, `${where} is ${value}, not at most ${limit}`);
// Zero is what nobody has filled in.
const positive = (where, value, limit) => most(where, value, limit) && check(value > 0, `${where} is 0`);

const performance = read('performance.json');
if (performance) {
  check(performance.version === version && performance.commit === commit, `performance.json is about ${performance.version}, commit ${performance.commit}`);
  check(text(performance.date) && !Number.isNaN(Date.parse(performance.date)), 'performance.json has no date');
  const hosts = performance.hosts ?? [];
  const roles = hosts.map((host) => host.role);
  for (const [role, count] of [['delaymesh', 3], ['redis-leader', 1], ['redis-follower', 1], ['etcd', 3], ['client', 1], ['receiver', 1]]) {
    check(roles.filter((r) => r === role).length >= count, `performance.json needs ${count} host(s) with the role ${role}`);
  }
  const names = (role) => new Set(hosts.filter((host) => role.includes(host.role)).map((host) => host.name));
  const nodes = names(['delaymesh']);
  check(nodes.size >= 3, 'The nodes were not on hosts of their own');
  check(names(['etcd']).size >= 3, 'The servers of ETCD were not on hosts of their own');
  check(names(['redis-leader', 'redis-follower']).size >= 2, 'The two servers of Redis were on one host');
  for (const other of names(['client', 'receiver', 'redis-leader', 'redis-follower', 'etcd'])) check(!nodes.has(other), `${other} was also the host of a node`);
  for (const host of hosts) {
    for (const key of ['name', 'cpu', 'memory', 'disk', 'network', 'system']) check(text(host[key]), `A host with the role ${host.role} has no ${key}`);
  }
  for (const key of ['java', 'redis', 'etcd']) check(text(performance.versions?.[key]), `performance.json does not tell the version of ${key}`);
  check(performance.conditions?.redis_aof === true, 'Redis has to use AOF');
  least('conditions.payload_bytes', performance.conditions?.payload_bytes, 1000);
  const r = performance.results ?? {};
  least('submissions.per_second_per_node', r.submissions?.per_second_per_node, 1000);
  least('submissions.seconds', r.submissions?.seconds, 300);
  positive('submissions.p99_millis', r.submissions?.p99_millis, 100);
  least('deliveries.per_second_per_node', r.deliveries?.per_second_per_node, 1000);
  least('deliveries.seconds', r.deliveries?.seconds, 300);
  positive('precision.p99_millis', r.precision?.p99_millis, 1000);
  least('precision.messages', r.precision?.messages, 1);
  least('backlog.messages_per_node', r.backlog?.messages_per_node, 1_000_000);
  least('backlog.hours', r.backlog?.hours, 4);
  check(r.backlog?.heap_stable === true && r.backlog?.heap_independent_of_later_messages === true, 'The memory was not stable, or depended on messages that are due later');
  most('lost', performance.lost, 0);
  least('capacity.client_factor', performance.capacity?.client_factor, 2);
  least('capacity.receiver_factor', performance.capacity?.receiver_factor, 2);
  most('clock_offset_millis.before', performance.clock_offset_millis?.before, 100);
  most('clock_offset_millis.after', performance.clock_offset_millis?.after, 100);
}

const trials = read('trials.json');
if (trials) {
  const people = Array.isArray(trials) ? trials : [];
  check(new Set(people.map((p) => p.person)).size >= 3, 'trials.json needs three different people');
  const release = version.replace(/-.*/, '');
  for (const p of people) {
    check(text(p.person) && !p.person.includes('@'), 'A trial has no name or alias, or one with an e-mail address');
    check(p.involved_in_development === false, `${p.person} was involved in the development`);
    check(p.version === version || (typeof p.version === 'string' && p.version.startsWith(`${release}-`)), `${p.person} tried the version ${p.version}`);
    for (const way of ['compose', 'host', 'kubernetes']) positive(`${p.person}: minutes.${way}`, p.minutes?.[way], 30);
    check(Array.isArray(p.problems) && p.problems.every((q) => text(q.description) && text(q.resolution)), `Not every problem of ${p.person} has a description and a resolution`);
  }
}
problems.forEach((problem) => console.error(problem));
process.exit(problems.length ? 1 : 0);
