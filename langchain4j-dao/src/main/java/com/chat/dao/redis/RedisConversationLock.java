package com.chat.dao.redis;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 按会话串行化的 Redis 分布式锁（SET NX PX + 看门狗续期 + Lua 校验删除），
 * 防止同一会话并发请求覆盖会话记忆。
 */
@Component
public class RedisConversationLock {

    private static final Logger log = LoggerFactory.getLogger(RedisConversationLock.class);
    private static final int MAX_ID_LENGTH = 128;

    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);
    private static final DefaultRedisScript<Long> RENEW_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final Duration leaseTime;
    private final Duration waitTime;
    private final Duration retryInterval;
    private final ScheduledExecutorService renewScheduler;

    public RedisConversationLock(StringRedisTemplate redisTemplate,
                                 @Value("${chat.memory.lock.key-prefix:chat:lock:}") String keyPrefix,
                                 @Value("${chat.memory.lock.lease-time:30s}") Duration leaseTime,
                                 @Value("${chat.memory.lock.wait-time:3s}") Duration waitTime,
                                 @Value("${chat.memory.lock.retry-interval:100ms}") Duration retryInterval) {
        if (keyPrefix == null || keyPrefix.isBlank()) {
            throw new IllegalArgumentException("chat.memory.lock.key-prefix must not be blank");
        }
        if (leaseTime == null || leaseTime.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.memory.lock.lease-time must be positive");
        }
        if (waitTime == null || waitTime.isNegative()) {
            throw new IllegalArgumentException("chat.memory.lock.wait-time must not be negative");
        }
        if (retryInterval == null || retryInterval.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.memory.lock.retry-interval must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.keyPrefix = keyPrefix;
        this.leaseTime = leaseTime;
        this.waitTime = waitTime;
        this.retryInterval = retryInterval;
        this.renewScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "chat-redis-lock-renewer");
            t.setDaemon(true);
            return t;
        });
    }

    public <T> T execute(Object conversationId, Supplier<T> action) {
        try (LockHandle ignored = acquire(conversationId)) {
            return action.get();
        }
    }

    /**
     * 获取会话锁并在调用方关闭句柄时释放，用于流式响应这类跨回调的生命周期。
     */
    public LockHandle acquire(Object conversationId) {
        String key = key(conversationId);
        String token = UUID.randomUUID().toString();
        long deadline = System.nanoTime() + waitTime.toNanos();
        while (!tryAcquire(key, token)) {
            if (System.nanoTime() >= deadline) {
                throw new ConversationLockTimeoutException("会话正在处理中，请稍后重试");
            }
            try {
                Thread.sleep(retryInterval.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConversationLockTimeoutException("等待会话锁时线程被中断");
            }
        }
        long renewPeriod = Math.max(1000L, leaseTime.toMillis() / 3);
        ScheduledFuture<?> renewal = renewScheduler.scheduleAtFixedRate(
                () -> renew(key, token), renewPeriod, renewPeriod, TimeUnit.MILLISECONDS);
        return new LockHandleImpl(key, token, renewal);
    }

    private boolean tryAcquire(String key, String token) {
        return Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(key, token, leaseTime));
    }

    private void renew(String key, String token) {
        try {
            Long result = redisTemplate.execute(RENEW_SCRIPT, List.of(key), token, String.valueOf(leaseTime.toMillis()));
            if (result == null || result == 0L) {
                log.warn("Chat lock renewal skipped, lock key {} no longer owned by this instance", key);
            }
        } catch (RuntimeException e) {
            log.warn("Failed to renew chat lock at key {}", key, e);
        }
    }

    private void release(String key, String token) {
        try {
            redisTemplate.execute(RELEASE_SCRIPT, List.of(key), token);
        } catch (RuntimeException e) {
            log.warn("Failed to release chat lock at key {}, it will expire by ttl", key, e);
        }
    }

    private String key(Object conversationId) {
        if (conversationId == null) {
            throw new IllegalArgumentException("conversationId must not be null");
        }
        String id = String.valueOf(conversationId);
        if (id.isBlank() || id.length() > MAX_ID_LENGTH
                || id.chars().anyMatch(c -> c < 0x20 || c == 0x7f)) {
            throw new IllegalArgumentException("Invalid conversationId");
        }
        return keyPrefix + id;
    }

    @PreDestroy
    public void shutdown() {
        renewScheduler.shutdownNow();
    }

    public interface LockHandle extends AutoCloseable {
        @Override
        void close();
    }

    private final class LockHandleImpl implements LockHandle {

        private final String key;
        private final String token;
        private final ScheduledFuture<?> renewal;
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();

        private LockHandleImpl(String key, String token, ScheduledFuture<?> renewal) {
            this.key = key;
            this.token = token;
            this.renewal = renewal;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                renewal.cancel(false);
                release(key, token);
            }
        }
    }
}
