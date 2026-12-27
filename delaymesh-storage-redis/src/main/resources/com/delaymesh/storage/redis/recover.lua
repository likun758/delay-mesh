-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Returns an interrupted delivery to pending, due immediately.
--
-- KEYS: 1 epoch, 2 msg, 3 st, 4 att, 5 inflight, 6 bkt of the current time, 7 stat
-- ARGV: 1 epoch, 2 message_id, 3 attempt_id, 4 current time, 5 entry for att without the attempt,
--       6 when msg expires, and st without an idempotency key,
--       7 how long after deliver_at st has to exist with an idempotency key, 8 when bkt expires
-- Returns {'RECOVERED'}, {'NOT_INTERRUPTED'} or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

local state = redis.call('HMGET', KEYS[3], 'status', 'attempt_id', 'attempt', 'deliver_at',
  'idempotency_hash', 'lease_until', 'attempt_epoch')
if state[1] ~= 'delivering' or state[2] ~= ARGV[3] then
  return {'NOT_INTERRUPTED'}
end
if tonumber(state[6]) > tonumber(ARGV[4]) and tonumber(state[7]) >= tonumber(ARGV[1]) then
  return {'NOT_INTERRUPTED'}
end
local expiry = tonumber(ARGV[6])
if state[5] then
  expiry = math.max(expiry, tonumber(state[4]) + tonumber(ARGV[7]))
end
expiry = string.format('%.0f', expiry)

redis.call('ZREM', KEYS[5], ARGV[2])
redis.call('HDEL', KEYS[3], 'attempt_id', 'attempt_epoch', 'lease_until')
redis.call('HSET', KEYS[3], 'status', 'pending', 'next_attempt_at', ARGV[4])
redis.call('PEXPIREAT', KEYS[3], expiry)
redis.call('PEXPIREAT', KEYS[2], ARGV[6])
redis.call('HINCRBY', KEYS[7], 'pending', redis.call('ZADD', KEYS[6], ARGV[4], ARGV[2]))
redis.call('PEXPIREAT', KEYS[6], ARGV[8])

redis.call('LPUSH', KEYS[4], '{"attempt":' .. state[3] .. ',' .. string.sub(ARGV[5], 2))
redis.call('LTRIM', KEYS[4], 0, 19)
redis.call('PEXPIREAT', KEYS[4], expiry)
if tonumber(expiry) > tonumber(redis.call('HGET', KEYS[7], 'latest_state_expiry') or '0') then
  redis.call('HSET', KEYS[7], 'latest_state_expiry', expiry)
end
return {'RECOVERED'}
