-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Adds messages to one shard of the index that the list of messages is read from. A message that is
-- already in any part is skipped: it keeps its time, and there are never copies in later parts.
--
-- KEYS: the parts of the shard that the caller knows, and the next one
-- ARGV: 1 when the parts expire, 2 how many entries a part has before the next one is used,
--       then for each message: deliver_at, message_id
-- Returns {'INDEXED', number of parts}, or {'MORE_PARTS'} without any change if the last one of KEYS
-- exists already: there may be others after it

if redis.call('EXISTS', KEYS[#KEYS]) == 1 then
  return {'MORE_PARTS'}
end
-- Reading ends at the first part that is missing. The caller may know too many, because a failover
-- of Redis can lose the last ones.
local parts = 0
while redis.call('EXISTS', KEYS[parts + 1]) == 1 do
  parts = parts + 1
end
local current = math.max(parts, 1)
if redis.call('ZCARD', KEYS[current]) >= tonumber(ARGV[2]) then
  current = current + 1
end

local added = false
for i = 3, #ARGV, 2 do
  local found = false
  for part = 1, #KEYS do
    if redis.call('ZSCORE', KEYS[part], ARGV[i + 1]) then
      found = true
      break
    end
  end
  if not found then
    redis.call('ZADD', KEYS[current], ARGV[i], ARGV[i + 1])
    added = true
  end
end
if added then
  redis.call('PEXPIREAT', KEYS[current], ARGV[1])
  parts = math.max(parts, current)
end
return {'INDEXED', tostring(parts)}
