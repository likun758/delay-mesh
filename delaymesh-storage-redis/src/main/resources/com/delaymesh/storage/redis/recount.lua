-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Counts the pending messages, and corrects their number.
--
-- KEYS: 1 epoch, 2 stat, 3 and the following: every bkt in which there can be a pending message
-- ARGV: 1 epoch, 2 the latest_state_expiry from which on there can be further ones
-- Returns {'CORRECTED', number}, {'STALE_EPOCH', current epoch}, or {'MORE'} if KEYS lacks some

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

if tonumber(redis.call('HGET', KEYS[2], 'latest_state_expiry') or '0') >= tonumber(ARGV[2]) then
  return {'MORE'}
end
local pending = 0
for i = 3, #KEYS do
  pending = pending + redis.call('ZCARD', KEYS[i])
end
pending = string.format('%.0f', pending)
redis.call('HSET', KEYS[2], 'pending', pending)
return {'CORRECTED', pending}
