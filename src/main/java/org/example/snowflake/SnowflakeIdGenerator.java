package org.example.snowflake;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 类 Snowflake 分布式 ID 生成器。
 * 64-bit: 1(符号),一定是0,表示是个正数 | 41(时间戳) | 5(dcId) | 5(workerId) | 12(序列号)
 * CAS 无锁：(timestamp, sequence) 打包到一个 AtomicLong，单次 CAS 完成自增。
 *   sequence     12位：同一毫秒内最多 4096 个 ID，0 ~ 4095
 *   workerId      5位：最多 32 台机器，0 ~ 31
 *   datacenterId  5位：最多 32 个机房，0 ~ 31
 *   timestamp    41位：毫秒时间戳，够用约 69 年
 *   只靠时间戳不够。比如同一毫秒内一个线程生成多个 ID，会重复。所以需要 sequence。
 *   不同机器同一毫秒也可能生成一样的时间戳和 sequence，所以需要：
 *   datacenterId
 *   workerId
 *   private static final long EPOCH = 1609459200000L; // 2021-01-01
 *   Snowflake 不直接存完整时间戳，而是存：
 *   当前时间 - EPOCH
 *   比如当前时间是：
 *   2026-07-13
 *   存的不是完整毫秒，而是距离 2021-01-01 过了多少毫秒。
 *   这样可以少占 bit。
 */
public class SnowflakeIdGenerator {

    private static final long EPOCH = 1609459200000L; // 2021-01-01

    private static final int SEQUENCE_BITS    = 12;
    private static final int WORKER_BITS      = 5;
    private static final int DATACENTER_BITS  = 5;

    private static final long MAX_SEQUENCE = (1L << SEQUENCE_BITS) - 1;   // 4095

    private static final int WORKER_SHIFT     = SEQUENCE_BITS;                               // 12
    private static final int DATACENTER_SHIFT = SEQUENCE_BITS + WORKER_BITS;                 // 17
    private static final int TIMESTAMP_SHIFT  = SEQUENCE_BITS + WORKER_BITS + DATACENTER_BITS; // 22

    private final long datacenterId;
    private final long workerId;
    /**
     *   存储的是 timestamp + sequence
     *   所以 state 的结构是：
     *   state = timestamp << 12 | sequence
     *   也就是：
     *     前面 11 位 0 (不用)| 中间 41 位 timestamp | 后面 12 位 sequence
     *   举例:
     *   timestamp 是
     *   00000000000000000000000000000000001100100
     *   seq是
     *   000000000111
     *   那么 state是
     *     00000000000 00000000000000000000000000000000001100100 000000000111
     */
    private final AtomicLong state = new AtomicLong(0);

    public SnowflakeIdGenerator(long datacenterId, long workerId) {
        this.datacenterId = datacenterId;
        this.workerId = workerId;
    }

    public long nextId() {
        while (true) {
            long oldState = state.get();
            long now = System.currentTimeMillis();
            long oldTs  = oldState >>> SEQUENCE_BITS;
            long oldSeq = oldState & MAX_SEQUENCE;

            // 时钟回拨：当前时间小于上次生成 ID 的时间，直接拒绝生成。
            if (now < oldTs + EPOCH) {
                throw new IllegalStateException("Clock moved backwards");
            }

            long ts = now - EPOCH;
            long newSeq;
            if (ts == oldTs) {
                newSeq = oldSeq + 1;
                if (newSeq > MAX_SEQUENCE) continue; // 序列号耗尽，自旋等下一毫秒
            } else {
                newSeq = 0;
            }

            long newState = (ts << SEQUENCE_BITS) | newSeq;
            //如果state cas成功，那么就肯定不会冲突了
            if (state.compareAndSet(oldState, newState)) {
                return (ts << TIMESTAMP_SHIFT)
                     | (datacenterId << DATACENTER_SHIFT)
                     | (workerId << WORKER_SHIFT)
                     | newSeq;
            }
        }
    }
}
