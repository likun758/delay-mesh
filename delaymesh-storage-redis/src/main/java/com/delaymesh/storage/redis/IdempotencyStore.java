// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.IdempotencyRecord;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Keeps the records of idempotency keys. They do not belong to a time wheel. */
final class IdempotencyStore {
    private final RedisLink link;
    private final RedisKeys keys;
    private final Expiry expiry;

    IdempotencyStore(RedisLink link, RedisKeys keys, Expiry expiry) {
        this.link = link;
        this.keys = keys;
        this.expiry = expiry;
    }

    IdempotencyRecord reserve(IdempotencyRecord record) {
        ScriptReply reply =
                link.run(
                        RedisScript.RESERVE,
                        List.of(keys.idempotency(record.keyHash())),
                        List.of(
                                record.messageId(),
                                Long.toString(record.deliverAt()),
                                record.fingerprint(),
                                expiryOf(record)));
        return new IdempotencyRecord(
                record.keyHash(), reply.text(1), Long.parseLong(reply.text(2)), reply.text(3));
    }

    Optional<IdempotencyRecord> find(String keyHash) {
        Map<String, String> fields = link.read(RedisRequest.hgetall(keys.idempotency(keyHash)));
        return fields.isEmpty()
                ? Optional.empty()
                : Optional.of(
                        new IdempotencyRecord(
                                keyHash,
                                fields.get("message_id"),
                                Long.parseLong(fields.get("deliver_at")),
                                fields.get("fingerprint")));
    }

    boolean replace(IdempotencyRecord expected, IdempotencyRecord updated) {
        return link.run(
                        RedisScript.REPLACE,
                        List.of(keys.idempotency(expected.keyHash())),
                        List.of(
                                expected.messageId(),
                                Long.toString(expected.deliverAt()),
                                expected.fingerprint(),
                                updated.messageId(),
                                Long.toString(updated.deliverAt()),
                                updated.fingerprint(),
                                expiryOf(updated)))
                .is("REPLACED");
    }

    private String expiryOf(IdempotencyRecord record) {
        return Long.toString(expiry.idempotencyRecord(record.deliverAt()));
    }
}
