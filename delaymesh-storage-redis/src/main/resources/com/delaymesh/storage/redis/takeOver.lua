-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Sets the epoch of a time wheel, unless it is newer.
--
-- KEYS: 1 epoch
-- ARGV: 1 epoch
-- Returns {'TAKEN_OVER'} or {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

return {'TAKEN_OVER'}
