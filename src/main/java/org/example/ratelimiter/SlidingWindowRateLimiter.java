package org.example.ratelimiter;

import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 滑动窗口限流器。
 * 基于并发时间戳队列实现精确滑动窗口，AtomicInteger CAS 保证计数线程安全。
 */
public class SlidingWindowRateLimiter {

    private final long windowMs;
    private final int maxRequests;
    private final ConcurrentLinkedDeque<Long> timestamps = new ConcurrentLinkedDeque<>();
    private final AtomicInteger count = new AtomicInteger();

    public SlidingWindowRateLimiter(long windowMs, int maxRequests) {
        this.windowMs = windowMs;
        this.maxRequests = maxRequests;
    }

    public boolean tryAcquire() {
        long now = System.nanoTime();
        clearExpired(now);

        while (true) {
            int current = count.get();
            if (current >= maxRequests) return false;

            if (count.compareAndSet(current, current + 1)) {
                timestamps.offerLast(now);
                return true;
            }
        }
    }

    private void clearExpired(long now) {
        long windowNanos = windowMs * 1_000_000L;
        while (true) {
            Long oldest = timestamps.peekFirst();
            if (oldest == null || now - oldest < windowNanos) return;

            if (timestamps.pollFirst() != null) {
                count.decrementAndGet();
            }
        }
    }
}
