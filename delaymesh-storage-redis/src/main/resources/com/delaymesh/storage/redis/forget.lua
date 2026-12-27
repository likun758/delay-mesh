-- Copyright The DelayMesh Authors
-- SPDX-License-Identifier: Apache-2.0

-- Removes a delivery whose message has expired. Checks that again, because the message may have
-- been created once more since then.
--
-- KEYS: 1 inflight, 2 st
-- ARGV: 1 message_id
-- Returns {'FORGOTTEN'} or {'EXISTS'}

if redis.call('EXISTS', KEYS[2]) == 1 then
  return {'EXISTS'}
end
redis.call('ZREM', KEYS[1], ARGV[1])
return {'FORGOTTEN'}
