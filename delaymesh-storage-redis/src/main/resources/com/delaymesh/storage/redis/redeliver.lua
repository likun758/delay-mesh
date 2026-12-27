-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Returns a failed message to pending, due immediately.
--
-- KEYS: 1 epoch, 2 msg, 3 st, 4 att, 5 failed of deliver_at, 6 bkt of the current time, 7 stat
-- ARGV: 1 epoch, 2 message_id, 3 deliver_at that failed was chosen by, '' if st did not exist,
--       4 current time, 5 when msg expires, and st without an idempotency key,
--       6 how long after deliver_at st has to exist with an idempotency key, 7 when bkt expires
-- Returns {'REDELIVERED', state}, {'STATE_CONFLICT', state}, {'NOT_FOUND'},
--         {'CHANGED'} if failed is the wrong one, or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

local state = redis.call('HMGET', KEYS[3], 'status', 'deliver_at', 'idempotency_hash')
if not state[1] then
  return {'NOT_FOUND'}
end
if state[1] ~= 'failed' then
  return {'STATE_CONFLICT', redis.call('HGETALL', KEYS[3])}
end
if state[2] ~= ARGV[3] then
  return {'CHANGED'}
end
if redis.call('EXISTS', KEYS[2]) == 0 then
  return {'NOT_FOUND'}
end
local expiry = tonumber(ARGV[5])
if state[3] then
  expiry = math.max(expiry, tonumber(state[2]) + tonumber(ARGV[6]))
end
expiry = string.format('%.0f', expiry)

redis.call('ZREM', KEYS[5], ARGV[2])
redis.call('HSET', KEYS[3], 'status', 'pending', 'retry_count', 0, 'next_attempt_at', ARGV[4])
redis.call('PEXPIREAT', KEYS[3], expiry)
redis.call('PEXPIREAT', KEYS[4], expiry)
redis.call('PEXPIREAT', KEYS[2], ARGV[5])
redis.call('HINCRBY', KEYS[7], 'pending', redis.call('ZADD', KEYS[6], ARGV[4], ARGV[2]))
redis.call('PEXPIREAT', KEYS[6], ARGV[7])
if tonumber(expiry) > tonumber(redis.call('HGET', KEYS[7], 'latest_state_expiry') or '0') then
  redis.call('HSET', KEYS[7], 'latest_state_expiry', expiry)
end
return {'REDELIVERED', redis.call('HGETALL', KEYS[3])}
