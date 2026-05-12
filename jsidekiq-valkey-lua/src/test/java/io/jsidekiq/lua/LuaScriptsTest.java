package io.jsidekiq.lua;

import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LuaScriptsTest {
    @Test
    void loadsAllRuntimeScripts() {
        assertTrue(LuaScripts.ENQUEUE.contains("HSET"));
        assertTrue(LuaScripts.SCHEDULE.contains("ZADD"));
        assertTrue(LuaScripts.FETCH.contains("PROCESSING"));
        assertTrue(LuaScripts.ACK_SUCCESS.contains("DONE"));
        assertTrue(LuaScripts.SKIP_LOCKED.contains("SKIPPED"));
        assertTrue(LuaScripts.FAIL.contains("RETRY_SCHEDULED"));
        assertTrue(LuaScripts.MOVE_DUE.contains("ZRANGEBYSCORE"));
        assertTrue(LuaScripts.REQUEUE_STUCK.contains("leaseUntil"));
    }

    @Test
    void failsWhenScriptResourceIsMissing() throws Exception {
        var load = LuaScripts.class.getDeclaredMethod("load", String.class);
        load.setAccessible(true);

        InvocationTargetException exception = assertThrows(InvocationTargetException.class, () ->
                load.invoke(null, "missing.lua"));

        assertTrue(exception.getCause() instanceof IllegalStateException);
    }
}
