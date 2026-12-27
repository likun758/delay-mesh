-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Creates a pending message.
--
-- KEYS: 1 epoch, 2 msg, 3 st, 4 bkt of deliver_at, 5 stat
-- ARGV: 1 epoch, 2 message_id, 3 current time, 4 content, 5 deliver_at,
--       6 idempotency_hash or '', 7 when msg expires, 8 when st expires, 9 when bkt expires,
--       10... names and values of the fields of st
-- Returns {'CREATED'}, {'DUPLICATE', state}, {'ID_CONFLICT'}, {'TOO_OLD'} or
--         {'STALE_EPOCH', current epoch}

local current = redis.call('GET', KEYS[1]) or '0'
if tonumber(ARGV[1]) < tonumber(current) then
  return {'STALE_EPOCH', current}
end
if tonumber(ARGV[1]) > tonumber(current) then
  -- The string, because Lua would write a large number as 9.007199254741e+15.
  redis.call('SET', KEYS[1], ARGV[1])
end

if redis.call('EXISTS', KEYS[3]) == 1 then
  if ARGV[6] ~= '' and redis.call('HGET', KEYS[3], 'idempotency_hash') == ARGV[6] then
    return {'DUPLICATE', redis.call('HGETALL', KEYS[3])}
  end
  return {'ID_CONFLICT'}
end
-- PEXPIREAT would delete the message immediately.
if tonumber(ARGV[7]) <= tonumber(ARGV[3]) then
  return {'TOO_OLD'}
end

redis.call('SET', KEYS[2], ARGV[4])
redis.call('PEXPIREAT', KEYS[2], ARGV[7])
redis.call('HSET', KEYS[3], unpack(ARGV, 10))
redis.call('PEXPIREAT', KEYS[3], ARGV[8])
redis.call('HINCRBY', KEYS[5], 'pending', redis.call('ZADD', KEYS[4], ARGV[5], ARGV[2]))
redis.call('PEXPIREAT', KEYS[4], ARGV[9])
if tonumber(ARGV[8]) > tonumber(redis.call('HGET', KEYS[5], 'latest_state_expiry') or '0') then
  redis.call('HSET', KEYS[5], 'latest_state_expiry', ARGV[8])
end
return {'CREATED'}
