-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Records the result of a delivery. Does not check the epoch, so that a former Leader can do it.
--
-- KEYS: 1 msg, 2 st, 3 att, 4 inflight, 5 stat,
--       6 pending: bkt of the new next_attempt_at; failed: failed; delivered: missing
-- ARGV: 1 message_id, 2 attempt_id, 3 new status, 4 entry for att without the attempt,
--       5 last_error or '', 6 when st expires without an idempotency key,
--       7 how long after deliver_at st has to exist with an idempotency key,
--       8 pending: next_attempt_at; delivered: delivered_at; failed: missing,
--       9 pending: when bkt expires; otherwise missing
-- Returns {'RECORDED'} or {'IGNORED'}

-- Redis 5 can be configured to replicate the script instead of its writes. It would then reject all
-- writes after PTTL, in the middle of the script. Later versions always replicate the writes.
redis.replicate_commands()

local state = redis.call('HMGET', KEYS[2],
  'status', 'attempt_id', 'attempt', 'deliver_at', 'idempotency_hash')
if state[1] ~= 'delivering' or state[2] ~= ARGV[2] then
  return {'IGNORED'}
end
local expiry = tonumber(ARGV[6])
if state[5] then
  expiry = math.max(expiry, tonumber(state[4]) + tonumber(ARGV[7]))
end
expiry = string.format('%.0f', expiry)

redis.call('ZREM', KEYS[4], ARGV[1])
redis.call('HDEL', KEYS[2], 'attempt_id', 'attempt_epoch', 'lease_until')
redis.call('HSET', KEYS[2], 'status', ARGV[3])
if ARGV[5] ~= '' then
  redis.call('HSET', KEYS[2], 'last_error', ARGV[5])
end

if ARGV[3] == 'pending' then
  redis.call('HINCRBY', KEYS[2], 'retry_count', 1)
  redis.call('HSET', KEYS[2], 'next_attempt_at', ARGV[8])
  redis.call('PEXPIREAT', KEYS[2], expiry)
  redis.call('PEXPIREAT', KEYS[1], ARGV[6])
  redis.call('HINCRBY', KEYS[5], 'pending', redis.call('ZADD', KEYS[6], ARGV[8], ARGV[1]))
  redis.call('PEXPIREAT', KEYS[6], ARGV[9])
elseif ARGV[3] == 'failed' then
  redis.call('PEXPIREAT', KEYS[2], expiry)
  redis.call('PEXPIREAT', KEYS[1], expiry)
  redis.call('ZADD', KEYS[6], state[4], ARGV[1])
  -- The index lives as long as its last message. st tells how long this one lives.
  local ttl = redis.call('PTTL', KEYS[6])
  if ttl < 0 or ttl < redis.call('PTTL', KEYS[2]) then
    redis.call('PEXPIREAT', KEYS[6], expiry)
  end
else
  redis.call('HSET', KEYS[2], 'delivered_at', ARGV[8])
  redis.call('PEXPIREAT', KEYS[2], expiry)
  redis.call('DEL', KEYS[1])
end

redis.call('LPUSH', KEYS[3], '{"attempt":' .. state[3] .. ',' .. string.sub(ARGV[4], 2))
redis.call('LTRIM', KEYS[3], 0, 19)
redis.call('PEXPIREAT', KEYS[3], expiry)
if tonumber(expiry) > tonumber(redis.call('HGET', KEYS[5], 'latest_state_expiry') or '0') then
  redis.call('HSET', KEYS[5], 'latest_state_expiry', expiry)
end
return {'RECORDED'}
