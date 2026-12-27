// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.etcd.jetcd.KV;
import io.etcd.jetcd.Txn;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.CmpTarget;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.DeleteOption;
import io.etcd.jetcd.options.PutOption;
import java.util.List;

/** Converts conditions and writes to those of jetcd. */
final class Transaction {
    private final Cmp[] conditions;
    private final Op[] writes;

    /**
     * @param prefix is added to all keys
     * @throws IllegalArgumentException if there is no condition, or if there are too many
     */
    Transaction(String prefix, List<Condition> conditions, List<Write> writes) {
        if (conditions.isEmpty()) {
            throw new IllegalArgumentException("a write needs a condition");
        }
        if (conditions.size() > EtcdLimits.MAX_TRANSACTION_SIZE
                || writes.size() > EtcdLimits.MAX_TRANSACTION_SIZE) {
            throw new IllegalArgumentException(
                    "more than " + EtcdLimits.MAX_TRANSACTION_SIZE + " conditions or writes");
        }
        this.conditions =
                conditions.stream()
                        .map(condition -> convert(prefix, condition))
                        .toArray(Cmp[]::new);
        this.writes = writes.stream().map(write -> convert(prefix, write)).toArray(Op[]::new);
    }

    Txn on(KV client) {
        return client.txn().If(conditions).Then(writes);
    }

    private static Cmp convert(String prefix, Condition condition) {
        return switch (condition) {
            // To ETCD, a key that does not exist has revision 0.
            case Condition.Absent(String key) -> equal(prefix + key, CmpTarget.createRevision(0));
            case Condition.Unchanged(String key, long revision) ->
                    equal(prefix + key, CmpTarget.modRevision(revision));
            case Condition.SameCreation(String key, long revision) ->
                    equal(prefix + key, CmpTarget.createRevision(revision));
        };
    }

    private static Cmp equal(String key, CmpTarget<?> target) {
        return new Cmp(Bytes.of(key), Cmp.Op.EQUAL, target);
    }

    private static Op convert(String prefix, Write write) {
        return switch (write) {
            case Write.Put(String key, String value, long leaseId) ->
                    Op.put(
                            Bytes.of(prefix + key),
                            Bytes.of(value),
                            PutOption.builder().withLeaseId(leaseId).build());
            case Write.Delete(String key) ->
                    Op.delete(Bytes.of(prefix + key), DeleteOption.DEFAULT);
        };
    }
}
