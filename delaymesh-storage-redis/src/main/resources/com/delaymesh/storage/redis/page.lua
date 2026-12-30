-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Reads the members of an index after a position, in descending order of their times and then of
-- their bytes. Changes nothing.
--
-- KEYS: 1 the index, a sorted set of message_id by deliver_at
-- ARGV: 1 deliver_at and 2 message_id of the position, which does not have to exist,
--       3 how many members to return at most
-- Returns {'PAGE', {message_id, deliver_at, ...}}, or {'MISSING'} if there is no such index

if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'MISSING'}
end

-- Like Redis orders members. The operator < of Lua depends on the locale of the server.
local function isLess(a, b)
  for i = 1, math.min(#a, #b) do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then
      return x < y
    end
  end
  return #a < #b
end

-- Hundreds of thousands can have the same time, so the position is found by a binary search.
local first = redis.call('ZCOUNT', KEYS[1], '(' .. ARGV[1], '+inf')
local last = first + redis.call('ZCOUNT', KEYS[1], ARGV[1], ARGV[1])
while first < last do
  local middle = math.floor((first + last) / 2)
  if isLess(redis.call('ZREVRANGE', KEYS[1], middle, middle)[1], ARGV[2]) then
    last = middle
  else
    first = middle + 1
  end
end
return {'PAGE',
  redis.call('ZREVRANGE', KEYS[1], first, first + tonumber(ARGV[3]) - 1, 'WITHSCORES')}
