-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Replaces the record of an idempotency key if it is the expected one.
--
-- KEYS: 1 idem
-- ARGV: 1 to 3 the expected message_id, deliver_at and fingerprint, 4 to 6 the new ones,
--       7 when the new record expires
-- Returns {'REPLACED'} or {'DIFFERENT'}

local existing = redis.call('HMGET', KEYS[1], 'message_id', 'deliver_at', 'fingerprint')
if existing[1] ~= ARGV[1] or existing[2] ~= ARGV[2] or existing[3] ~= ARGV[3] then
  return {'DIFFERENT'}
end
redis.call('HSET', KEYS[1], 'message_id', ARGV[4], 'deliver_at', ARGV[5], 'fingerprint', ARGV[6])
redis.call('PEXPIREAT', KEYS[1], ARGV[7])
return {'REPLACED'}
