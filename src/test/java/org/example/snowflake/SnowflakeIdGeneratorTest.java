/*
 * # SnowflakeIdGenerator — 分布式 ID 生成
 *
 * ## 64-bit 结构
 *
 *  0 | 00000000000000000000000000000000000000000 | 00000 | 00000 | 000000000000
 *  ↑                    ↑                          ↑       ↑          ↑
 * 符号(1)           时间戳(41)                   DC(5)   Worker(5)  序列号(12)
 *
 * | 段 | 位数 | 范围 | 说明 |
 * |----|------|------|------|
 * | 符号位      | 1  | 0          | 固定为 0，保证 ID 为正数 |
 * | 时间戳      | 41 | 0 ~ 2^41-1 | 毫秒级，相对 EPOCH（2021-01-01）的差值，可用约 69 年 |
 * | datacenterId | 5 | 0 ~ 31     | 数据中心编号 |
 * | workerId     | 5 | 0 ~ 31     | 工作节点编号 |
 * | sequence     | 12 | 0 ~ 4095  | 同一毫秒内的自增序列号 |
 *
 * ## 设计思路：CAS 无锁自旋
 *
 * 将 (timestamp, sequence) 打包到一个 AtomicLong（高位时间戳，低 12 位序列号），
 * 整个 nextId() 用 CAS 自旋完成：
 *
 * AtomicLong state = [  timestamp (高位)  |  sequence (低12位)  ]
 *                          ↕ CAS
 * 同一毫秒 → 递增 sequence
 * 跨毫秒   → 重置 sequence = 0，更新 timestamp
 * CAS 失败 → 重试（无锁，无阻塞）
 * 序列号耗尽（>4095）→ 自旋等下一毫秒
 *
 * ### 时钟回拨
 * nextId() 中检测 now < 上次记录的时间戳，直接抛 IllegalStateException 拒绝生成。
 *
 * ## API
 *
 * SnowflakeIdGenerator gen = new SnowflakeIdGenerator(1, 1); // datacenterId=1, workerId=1
 * long id = gen.nextId();
 *
 * // 从 ID 中提取各字段
 * long sequence   = id & 0xFFF;         // 低 12 位
 * long workerId   = (id >> 12) & 0x1F;  // 接下来 5 位
 * long dcId       = (id >> 17) & 0x1F;  // 接下来 5 位
 * long timestamp  = (id >> 22) + EPOCH; // 高 41 位 + EPOCH = 绝对毫秒时间戳
 *
 * ## 测试覆盖
 *
 * | 测试 | 验证点 |
 * |------|--------|
 * | idsAreUnique                  | 单线程 10000 个 ID 无重复 |
 * | concurrentUniqueness          | 8 线程各生成 5000 个，共 40000 个全部唯一 |
 * | idEncodesDatacenterAndWorker  | 从 ID 中提取 dcId/workerId 验证正确性 |
 * | clockBackwardsThrows          | 时钟回拨时拒绝生成 ID 并抛异常 |
 */
package org.example.snowflake;

import org.junit.jupiter.api.Test;
import java.lang.reflect.Field;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class SnowflakeIdGeneratorTest {

    // 测试单线程连续生成 ID 时不会重复。
    @Test
    void idsAreUnique() {
        SnowflakeIdGenerator gen = new SnowflakeIdGenerator(1, 1);
        Set<Long> ids = ConcurrentHashMap.newKeySet();
        for (int i = 0; i < 10_000; i++) assertTrue(ids.add(gen.nextId()));
    }

    // 测试多线程并发生成 ID 时仍然保持全局唯一。
    @Test
    void concurrentUniqueness() throws InterruptedException {
        SnowflakeIdGenerator gen = new SnowflakeIdGenerator(1, 1);
        int threads = 8, perThread = 5_000;
        Set<Long> ids = ConcurrentHashMap.newKeySet();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            pool.execute(() -> {
                for (int i = 0; i < perThread; i++) ids.add(gen.nextId());
                latch.countDown();
            });
        }
        latch.await();
        pool.shutdown();
        assertEquals(threads * perThread, ids.size());
    }

    // 测试生成的 64-bit ID 中正确编码 datacenterId 和 workerId。
    @Test
    void idEncodesDatacenterAndWorker() {
        SnowflakeIdGenerator gen = new SnowflakeIdGenerator(13, 7);
        long id = gen.nextId();
        assertEquals(7,  (id >> 12) & 0x1F);
        assertEquals(13, (id >> 17) & 0x1F);
    }

    // 测试时钟回拨时，生成器拒绝生成 ID 并抛异常。
    @Test
    void clockBackwardsThrows() throws Exception {
        SnowflakeIdGenerator gen = new SnowflakeIdGenerator(1, 1);

        Field stateField = SnowflakeIdGenerator.class.getDeclaredField("state");
        stateField.setAccessible(true);
        AtomicLong state = (AtomicLong) stateField.get(gen);
        //把这个相对时间戳再往未来推 10 秒
        long futureTimestamp = System.currentTimeMillis() - 1609459200000L + 10_000;
        state.set(futureTimestamp << 12);

        assertThrows(IllegalStateException.class, gen::nextId);
    }

}
