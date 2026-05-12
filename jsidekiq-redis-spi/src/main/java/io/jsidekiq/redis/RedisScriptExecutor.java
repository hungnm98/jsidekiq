package io.jsidekiq.redis;

import java.util.List;

public interface RedisScriptExecutor {
    <T> T eval(String script, List<String> keys, List<?> args, ScriptReturnType returnType);
}
