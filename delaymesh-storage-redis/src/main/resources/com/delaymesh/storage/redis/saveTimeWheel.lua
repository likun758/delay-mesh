-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Saves a time wheel, but never overwrites its hash tag nor lowers the next number.
--
-- KEYS: 1 meta
-- ARGV: 1 tw_id, 2 hash_tag, 3 number of the next time wheel
-- Returns {'SAVED', hash_tag that is stored}

redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2])
if tonumber(ARGV[3]) > tonumber(redis.call('HGET', KEYS[1], 'next_tw_id') or '0') then
  redis.call('HSET', KEYS[1], 'next_tw_id', ARGV[3])
end
return {'SAVED', redis.call('HGET', KEYS[1], ARGV[1])}
