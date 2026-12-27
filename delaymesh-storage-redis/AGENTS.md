# Rules for the Redis storage

These rules add to the [rules of the repository](../AGENTS.md). The keys and scripts are described in the [technical design](../docs/init/03-technical-design.md#5-存储), the details in the [spec](../docs/specs/m1-core/04-storage-redis.md).

**Keys**

- Only `RedisKeys` composes keys.
- A script gets every key it uses in `KEYS`, and all of them are in the same slot. A key that depends on stored data is read first; the script checks that the data has not changed and otherwise returns `CHANGED`.
- Never use `KEYS` or `SCAN` outside of tests, and only read from masters.

**Scripts**

- Each change of a message is one `.lua` file in `src/main/resources`, which starts with its `KEYS`, `ARGV` and results.
- No `TIME`: the time comes from the `Clock` of the plugin. No loops over an unknown number of items.
- Write large numbers with `string.format('%.0f', n)` or as the string that was passed. Lua turns them into `9.007199254741e+15` otherwise.
- Check everything before the first write, because an error does not undo earlier writes.
- Redis 5 can reject every write after a read such as `PTTL` or `HGETALL`. Call `redis.replicate_commands()` first, or read last.
- Set the expiry of every key that belongs to a message, raise `latest_state_expiry`, and change `pending` by the result of `ZADD` or `ZREM`.

**Commands**

- All commands go through `RedisLink`, which decides between `StorageUnavailableException` and `StorageTimeoutException`. If it is not certain that a write was not executed, it is a timeout.
- Never let Lettuce send a command again or queue it while it is disconnected.
- After a timeout, `ConnectionResetter` replaces the connection that was used, and only that one. No other timeout of Lettuce may be active, because it would hide this.
- Reads of many keys use the connection for scans.
- Errors and logs contain the code of a reply, never its text, because Redis may repeat arguments there.

**Tests**

- Run them with Redis 5.0, the latest version and a cluster: they differ in error formats, and only a cluster rejects keys in different slots.
