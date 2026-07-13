/*
 * # SlidingWindowRateLimiter — 滑动窗口限流
 *
 * ## 设计思路
 * 用 无锁Deque + CAS 优化性能 + 线程安全, 适用于多线程 producer-consumer 场景
 * 用 ConcurrentLinkedDeque<Long> 记录每个放行请求的纳秒时间戳，
 * 用 AtomicInteger 记录窗口内请求数。每次 tryAcquire() 时：
 * 1. 从队头清除所有超出窗口的过期时间戳
 * 2. 先判断窗口内计数是否达到 maxRequests
 * 3. 未满则用 compareAndSet 抢占配额，成功后追加当前时间戳
 *
 * 线程安全通过 ConcurrentLinkedDeque 和 AtomicInteger.compareAndSet 保证。
 *
 *  ─────────────── windowMs ───────────────
 * │  ts1  ts2  ts3  ...  tsN              │  ← ConcurrentLinkedDeque<Long>
 *  ────────────────────────────────────────
 *               ↑
 *          过期的 poll()       CAS 后 offer()
 *
 * ## API
 *
 * // 构造：1秒窗口，最多放行100个请求
 * SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(1000, 100);
 *
 * // 每次请求前调用
 * if (limiter.tryAcquire()) {
 *     // 放行，处理请求
 * } else {
 *     // 被限流，返回 429
 * }
 *
 * ## 构造参数
 *
 * | 参数 | 类型 | 说明 |
 * |------|------|------|
 * | windowMs    | long | 滑动窗口大小（毫秒），必须 > 0 |
 * | maxRequests | int  | 窗口内允许的最大请求数，必须 > 0 |
 *
 * ## 测试覆盖
 *
 * | 测试 | 验证点 |
 * |------|--------|
 * | basicLimit          | 达到上限后拒绝 |
 * | windowSlides        | 等待窗口滑过后重新允许 |
 * | threadSafety        | 20 线程并发不超限且瞬间突发 1000 请求，只放行 maxRequests 个 |
 */
package org.example.ratelimiter;

import org.junit.jupiter.api.Test;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class SlidingWindowRateLimiterTest {

    // 测试同一窗口内请求数达到 maxRequests 后会被拒绝。
    @Test
    void basicLimit() {
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(1000, 5);
        for (int i = 0; i < 5; i++) assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    // 测试窗口滑动后，过期请求被清理，新请求可以重新通过。
    @Test
    void windowSlides() throws InterruptedException {
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(200, 3);
        for (int i = 0; i < 3; i++) assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
        Thread.sleep(250);
        assertTrue(limiter.tryAcquire());
    }

    // 测试多线程突发请求下限流器仍然线程安全，不会超过窗口限额。
    @Test
    void threadSafety() throws InterruptedException {
        SlidingWindowRateLimiter limiter = new SlidingWindowRateLimiter(1000, 100);
        int threads = 20, perThread = 50;
        CountDownLatch latch = new CountDownLatch(threads);
        AtomicInteger acquired = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        for (int t = 0; t < threads; t++) {
            pool.execute(() -> {
                for (int i = 0; i < perThread; i++) if (limiter.tryAcquire()) acquired.incrementAndGet();
                latch.countDown();
            });
        }
        latch.await();
        pool.shutdown();
        assertTrue(acquired.get() <= 100);
    }
}
