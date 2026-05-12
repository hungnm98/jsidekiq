package io.jsidekiq.redisson;

import io.jsidekiq.redis.RedisScriptExecutor;
import io.jsidekiq.redis.ScriptReturnType;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.util.List;

public final class RedissonScriptExecutor implements RedisScriptExecutor {
    private final RedissonClient redisson;

    public RedissonScriptExecutor(RedissonClient redisson) {
        this.redisson = redisson;
    }

    @Override
    public <T> T eval(String script, List<String> keys, List<?> args, ScriptReturnType returnType) {
        List<Object> redissonKeys = List.copyOf(keys);
        return redisson.getScript(StringCodec.INSTANCE).eval(
                RScript.Mode.READ_WRITE,
                script,
                map(returnType),
                redissonKeys,
                args.toArray()
        );
    }

    private RScript.ReturnType map(ScriptReturnType returnType) {
        return switch (returnType) {
            case BOOLEAN -> RScript.ReturnType.BOOLEAN;
            case INTEGER -> RScript.ReturnType.LONG;
            case MULTI -> RScript.ReturnType.LIST;
            case VALUE -> RScript.ReturnType.VALUE;
        };
    }
}
