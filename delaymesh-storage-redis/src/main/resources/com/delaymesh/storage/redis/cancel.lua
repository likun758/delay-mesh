-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Cancels a pending message.
--
-- KEYS: 1 epoch, 2 msg, 3 st, 4 att, 5 bkt of next_attempt_at, 6 stat
-- ARGV: 1 epoch, 2 message_id, 3 next_attempt_at that bkt was chosen by, '' if st did not exist,
--       4 when st expires without an idempotency key,
--       5 how long after deliver_at st has to exist with an idempotency key
-- Returns {'CANCELLED', state}, {'STATE_CONFLICT', state}, {'NOT_FOUND'},
--         {'CHANGED'} if bkt is the wrong one, or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

local state = redis.call('HMGET', KEYS[3],
  'status', 'next_attempt_at', 'deliver_at', 'idempotency_hash')
if not state[1] then
  return {'NOT_FOUND'}
end
if state[1] ~= 'pending' then
  return {'STATE_CONFLICT', redis.call('HGETALL', KEYS[3])}
end
if state[2] ~= ARGV[3] then
  return {'CHANGED'}
end
local expiry = tonumber(ARGV[4])
if state[4] then
  expiry = math.max(expiry, tonumber(state[3]) + tonumber(ARGV[5]))
end
expiry = string.format('%.0f', expiry)

if redis.call('ZREM', KEYS[5], ARGV[2]) == 1 then
  redis.call('HINCRBY', KEYS[6], 'pending', -1)
end
redis.call('HSET', KEYS[3], 'status', 'cancelled')
redis.call('PEXPIREAT', KEYS[3], expiry)
redis.call('PEXPIREAT', KEYS[4], expiry)
redis.call('DEL', KEYS[2])
if tonumber(expiry) > tonumber(redis.call('HGET', KEYS[6], 'latest_state_expiry') or '0') then
  redis.call('HSET', KEYS[6], 'latest_state_expiry', expiry)
end
-- Last, because Redis 5 can be configured to reject writes after HGETALL.
return {'CANCELLED', redis.call('HGETALL', KEYS[3])}
