-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Registers an idempotency key unless it exists.
--
-- KEYS: 1 idem
-- ARGV: 1 message_id, 2 deliver_at, 3 fingerprint, 4 when the record expires
-- Returns the record in effect: {'RESERVED', message_id, deliver_at, fingerprint}

if redis.call('EXISTS', KEYS[1]) == 1 then
  local existing = redis.call('HMGET', KEYS[1], 'message_id', 'deliver_at', 'fingerprint')
  return {'RESERVED', existing[1], existing[2], existing[3]}
end
redis.call('HSET', KEYS[1], 'message_id', ARGV[1], 'deliver_at', ARGV[2], 'fingerprint', ARGV[3])
redis.call('PEXPIREAT', KEYS[1], ARGV[4])
return {'RESERVED', ARGV[1], ARGV[2], ARGV[3]}
