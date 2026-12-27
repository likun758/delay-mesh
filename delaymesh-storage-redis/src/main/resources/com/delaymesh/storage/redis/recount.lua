-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Corrects the number of pending messages.
--
-- KEYS: 1 epoch, 2 stat
-- ARGV: 1 epoch, 2 number of pending messages
-- Returns {'CORRECTED'} or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

redis.call('HSET', KEYS[2], 'pending', ARGV[2])
return {'CORRECTED'}
