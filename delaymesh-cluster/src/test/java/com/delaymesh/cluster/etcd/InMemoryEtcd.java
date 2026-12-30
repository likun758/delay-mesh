// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An ETCD in memory with the data of one cluster. Every node of a test opens a store of its own.
 *
 * <p>Leases do not expire by themselves, so that a test decides when it happens.
 */
public final class InMemoryEtcd {
    /** All changes of one revision. */
    record Change(long revision, List<EtcdEntry> puts, List<String> deletes) {}

    // Guarded by this.
    private final Map<String, EtcdEntry> entries = new HashMap<>();
    private final Map<Long, Set<String>> leases = new HashMap<>();
    private final List<Change> history = new ArrayList<>();
    private final Set<InMemoryWatch> watches = new HashSet<>();
    private long revision = 1;
    private long lastLease;

    /** Opens a store that is connected. */
    public InMemoryEtcdStore open() {
        return new InMemoryEtcdStore(this);
    }

    /** Writes a key without a condition, like an operator does. Returns the revision. */
    public synchronized long put(String key, String value) {
        execute(List.of(new Write.Put(key, value, 0)));
        return revision;
    }

    /** Deletes a key without a condition, like an operator does. */
    public synchronized void delete(String key) {
        execute(List.of(new Write.Delete(key)));
    }

    /** Ends a lease and deletes its keys. Returns false if it does not exist. */
    public synchronized boolean endLease(long leaseId) {
        Set<String> keys = leases.remove(leaseId);
        if (keys == null) {
            return false;
        }
        execute(keys.stream().<Write>map(Write.Delete::new).toList());
        return true;
    }

    /** Ends the lease of a key, as if its owner had not renewed it in time. */
    public synchronized void expire(String key) {
        long lease =
                leases.entrySet().stream()
                        .filter(entry -> entry.getValue().contains(key))
                        .map(Map.Entry::getKey)
                        .findFirst()
                        .orElseThrow();
        endLease(lease);
    }

    synchronized long grantLease() {
        lastLease++;
        leases.put(lastLease, new HashSet<>());
        return lastLease;
    }

    synchronized boolean hasLease(long leaseId) {
        return leases.containsKey(leaseId);
    }

    synchronized EtcdSnapshot snapshot() {
        return new EtcdSnapshot(revision, entries);
    }

    synchronized boolean commit(List<Condition> conditions, List<Write> writes) {
        requireDifferentKeys(writes);
        if (!conditions.stream().allMatch(this::holds)) {
            return false;
        }
        for (Write write : writes) {
            if (write instanceof Write.Put put
                    && put.leaseId() != 0
                    && !leases.containsKey(put.leaseId())) {
                throw new EtcdUnavailableException("the lease does not exist", null);
            }
        }
        execute(writes);
        return true;
    }

    /** Like ETCD, which checks this before the conditions, but accepts repeated deletes. */
    private static void requireDifferentKeys(List<Write> writes) {
        Set<String> puts = new HashSet<>();
        Set<String> deletes = new HashSet<>();
        for (Write write : writes) {
            boolean repeated =
                    switch (write) {
                        case Write.Put put -> !puts.add(put.key()) || deletes.contains(put.key());
                        case Write.Delete delete -> {
                            deletes.add(delete.key());
                            yield puts.contains(delete.key());
                        }
                    };
            if (repeated) {
                throw new EtcdUnavailableException("a key is written twice", null);
            }
        }
    }

    private boolean holds(Condition condition) {
        return switch (condition) {
            case Condition.Absent(String key) -> !entries.containsKey(key);
            case Condition.Unchanged(String key, long expected) ->
                    entries.containsKey(key) && entries.get(key).modRevision() == expected;
            case Condition.SameCreation(String key, long expected) ->
                    entries.containsKey(key) && entries.get(key).createRevision() == expected;
        };
    }

    private void execute(List<Write> writes) {
        long next = revision + 1;
        List<EtcdEntry> puts = new ArrayList<>();
        List<String> deletes = new ArrayList<>();
        for (Write write : writes) {
            switch (write) {
                case Write.Put(String key, String value, long leaseId) -> {
                    EtcdEntry former = entries.get(key);
                    long created = former == null ? next : former.createRevision();
                    EtcdEntry entry = new EtcdEntry(key, value, created, next);
                    entries.put(key, entry);
                    attach(key, leaseId);
                    puts.add(entry);
                }
                case Write.Delete(String key) -> {
                    if (entries.remove(key) != null) {
                        attach(key, 0);
                        deletes.add(key);
                    }
                }
            }
        }
        // Like in ETCD, deleting nothing does not create a revision.
        if (!puts.isEmpty() || !deletes.isEmpty()) {
            revision = next;
            Change change = new Change(revision, puts, deletes);
            history.add(change);
            watches.forEach(watch -> watch.add(change));
        }
    }

    private void attach(String key, long leaseId) {
        leases.values().forEach(keys -> keys.remove(key));
        if (leaseId != 0) {
            leases.get(leaseId).add(key);
        }
    }

    /** Returns false if the revision before has not been reached yet. */
    synchronized boolean addWatch(InMemoryWatch watch, long fromRevision) {
        if (revision < fromRevision - 1) {
            return false;
        }
        history.stream().filter(change -> change.revision() >= fromRevision).forEach(watch::add);
        watches.add(watch);
        return true;
    }

    synchronized void removeWatch(InMemoryWatch watch) {
        watches.remove(watch);
    }
}
