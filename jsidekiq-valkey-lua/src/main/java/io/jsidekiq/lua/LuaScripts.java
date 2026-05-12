package io.jsidekiq.lua;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

public final class LuaScripts {
    public static final String ENQUEUE = load("enqueue.lua");
    public static final String SCHEDULE = load("schedule.lua");
    public static final String FETCH = load("fetch.lua");
    public static final String ACK_SUCCESS = load("ack_success.lua");
    public static final String SKIP_LOCKED = load("skip_locked.lua");
    public static final String FAIL = load("fail.lua");
    public static final String MOVE_DUE = load("move_due.lua");
    public static final String REQUEUE_STUCK = load("requeue_stuck.lua");

    private LuaScripts() {
    }

    private static String load(String name) {
        String path = "/io/jsidekiq/lua/" + name;
        try (var in = LuaScripts.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Missing Lua script " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
