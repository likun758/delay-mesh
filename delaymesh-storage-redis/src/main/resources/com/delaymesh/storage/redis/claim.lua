-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Claims a pending message for one delivery. Its expiry stays the same, because it depends on
-- next_attempt_at, which does not change.
--
-- KEYS: 1 epoch, 2 msg, 3 st, 4 bkt of next_attempt_at, 5 inflight, 6 stat
-- ARGV: 1 epoch, 2 message_id, 3 next_attempt_at that bkt was chosen by, '' if st did not exist,
--       4 attempt_id, 5 lease_until
-- Returns {'CLAIMED', state, content}, {'NOT_PENDING'}, {'EXPIRED'} if only the index was left,
--         {'CHANGED'} if bkt is the wrong one, or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

local state = redis.call('HMGET', KEYS[3], 'status', 'next_attempt_at')
if state[1] and state[1] ~= 'pending' then
  return {'NOT_PENDING'}
end
if (state[2] or '') ~= ARGV[3] then
  return {'CHANGED'}
end
local content = state[1] and redis.call('GET', KEYS[2])
local removed = redis.call('ZREM', KEYS[4], ARGV[2])
if removed == 1 then
  redis.call('HINCRBY', KEYS[6], 'pending', -1)
end
if not content then
  return {removed == 1 and 'EXPIRED' or 'NOT_PENDING'}
end

redis.call('HINCRBY', KEYS[3], 'attempt', 1)
redis.call('HSET', KEYS[3], 'status', 'delivering', 'attempt_id', ARGV[4],
  'attempt_epoch', ARGV[1], 'lease_until', ARGV[5])
redis.call('ZADD', KEYS[5], ARGV[5], ARGV[2])
return {'CLAIMED', redis.call('HGETALL', KEYS[3]), content}
