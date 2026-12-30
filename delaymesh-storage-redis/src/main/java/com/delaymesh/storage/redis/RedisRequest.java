// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.ScoredValue;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.CommandOutput;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.MapOutput;
import io.lettuce.core.output.NestedMultiOutput;
import io.lettuce.core.output.ScoredValueListOutput;
import io.lettuce.core.output.ValueListOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandType;
import io.netty.buffer.ByteBuf;
import java.util.List;
import java.util.Map;

/**
 * A command that knows whether it may have reached Redis. Without that, a failure could not be
 * reported as certain.
 */
final class RedisRequest<T> extends AsyncCommand<String, String, T> {
    private final String title;
    private volatile boolean written;

    private RedisRequest(
            String title,
            CommandType type,
            CommandOutput<String, String, T> output,
            CommandArgs<String, String> args) {
        super(new Command<>(type, output, args));
        this.title = title;
    }

    private static <T> RedisRequest<T> of(
            CommandType type,
            CommandOutput<String, String, T> output,
            CommandArgs<String, String> args) {
        return new RedisRequest<>(type.name(), type, output, args);
    }

    private static CommandArgs<String, String> args() {
        return new CommandArgs<>(StringCodec.UTF8);
    }

    static RedisRequest<String> get(String key) {
        return of(CommandType.GET, new ValueOutput<>(StringCodec.UTF8), args().addKey(key));
    }

    static RedisRequest<String> hget(String key, String field) {
        return of(
                CommandType.HGET,
                new ValueOutput<>(StringCodec.UTF8),
                args().addKey(key).add(field));
    }

    /** The result has a value for each field, null if it is missing. */
    static RedisRequest<List<String>> hmget(String key, String... fields) {
        CommandArgs<String, String> args = args().addKey(key);
        for (String field : fields) {
            args.add(field);
        }
        return of(CommandType.HMGET, new ValueListOutput<>(StringCodec.UTF8), args);
    }

    static RedisRequest<Map<String, String>> hgetall(String key) {
        return of(CommandType.HGETALL, new MapOutput<>(StringCodec.UTF8), args().addKey(key));
    }

    static RedisRequest<Long> hdel(String key, String field) {
        return of(
                CommandType.HDEL,
                new IntegerOutput<>(StringCodec.UTF8),
                args().addKey(key).add(field));
    }

    static RedisRequest<Long> zcard(String key) {
        return of(CommandType.ZCARD, new IntegerOutput<>(StringCodec.UTF8), args().addKey(key));
    }

    /** Reads the members with the lowest scores. Both limits are inclusive. */
    static RedisRequest<List<ScoredValue<String>>> zrangebyscore(
            String key, long min, long max, int count) {
        return of(
                CommandType.ZRANGEBYSCORE,
                new ScoredValueListOutput<>(StringCodec.UTF8),
                args().addKey(key)
                        .add(min)
                        .add(max)
                        .add("WITHSCORES")
                        .add("LIMIT")
                        .add(0)
                        .add(count));
    }

    static RedisRequest<List<String>> lrange(String key, long first, long last) {
        return of(
                CommandType.LRANGE,
                new ValueListOutput<>(StringCodec.UTF8),
                args().addKey(key).add(first).add(last));
    }

    /** Runs a script that Redis has loaded. */
    static RedisRequest<List<Object>> evalsha(
            RedisScript script, List<String> keys, List<String> values) {
        return script(CommandType.EVALSHA, script, script.sha1(), keys, values);
    }

    /** Runs a script by its text, which also loads it. */
    static RedisRequest<List<Object>> eval(
            RedisScript script, List<String> keys, List<String> values) {
        return script(CommandType.EVAL, script, script.text(), keys, values);
    }

    private static RedisRequest<List<Object>> script(
            CommandType type,
            RedisScript script,
            String textOrSha1,
            List<String> keys,
            List<String> values) {
        CommandArgs<String, String> args =
                args().add(textOrSha1).add(keys.size()).addKeys(keys).addValues(values);
        return new RedisRequest<>(
                script.title(), type, new NestedMultiOutput<>(StringCodec.UTF8), args);
    }

    /** The name in logs and exceptions. */
    String title() {
        return title;
    }

    /** Returns whether a part of the command may have been sent. */
    boolean isWritten() {
        return written;
    }

    @Override
    public void encode(ByteBuf buffer) {
        written = true;
        super.encode(buffer);
    }

    /** Leaves out the arguments and the output, which Lettuce would log at the debug level. */
    @Override
    public String toString() {
        return "RedisRequest[" + title + "]";
    }
}
