/*
 * # CheckpointCoordinator — 类 Flink Checkpoint
 *
 * 类 Flink 设计：
 * - Coordinator 负责触发 checkpoint，并给所有有状态 Operator 分配同一个 checkpointId。
 * - 每个 Operator 实现 CheckpointableOperator，通过 snapshotState(checkpointId) 保存当前状态，
 *   通过 restoreState(checkpointId) 恢复到指定快照。
 * - 所有 Operator 都 snapshot 成功，才说明本次 checkpoint 成功。
 * - 任意 Operator snapshot 超时或失败，本次 checkpoint 失败，并回滚到上一次成功 checkpoint。
 *
 * Barrier 对齐简化：
 * - 真实 Flink 中，barrier 会随着数据流向下游传播；多输入 Operator 要等同一个 checkpointId
 *   的 barrier 都到齐，才能 snapshot。
 * - 本题没有真实数据流，因此用 triggerCheckpoint() 生成 checkpointId，
 *   并等待所有 Operator 对这个 checkpointId 完成 snapshot，模拟 barrier 对齐。
 *
 * ## 核心类
 *
 * | 类 | 职责 |
 * |---|---|
 * | CheckpointableOperator | Operator 接口，定义 snapshotState / restoreState |
 * | SampleOperator         | 示例有状态 Operator，用 value 表示状态，用 snapshots 保存快照 |
 * | CheckpointCoordinator  | 触发 checkpoint、等待所有 snapshot、失败后 rollback |
 * | CheckpointException    | checkpoint 失败时抛出的异常 |
 *
 * ## 执行流程
 *
 * triggerCheckpoint()
 *   ↓
 * 生成 checkpointId
 *   ↓
 * 并行调用所有 Operator 的 snapshotState(checkpointId)
 *   ↓
 * 全部成功：lastCompleted = checkpointId
 *   ↓
 * 任一超时/失败：取消本次 checkpoint，restoreState(lastCompleted)
 *
 * ## 测试覆盖
 *
 * | 测试 | 验证点 |
 * |------|--------|
 * | allSucceed        | 两个 Operator 都成功 snapshot，本次 checkpoint 才成功 |
 * | timeout_rollsBack | 某个 Operator snapshot 超时后，所有 Operator 回滚到上次成功状态 |
 */
package org.example.checkpoint;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class CheckpointCoordinatorTest {

    // 测试两个 Operator 都 snapshot 成功时，本次 checkpoint 才算成功。
    @Test
    void allSucceed() {
        SampleOperator op1 = new SampleOperator();
        SampleOperator op2 = new SampleOperator();
        op1.value = 10;
        op2.value = 20;
        CheckpointCoordinator coord = new CheckpointCoordinator(Arrays.asList(op1, op2), 1000);

        long checkpointId = coord.triggerCheckpoint();

        assertEquals(10, op1.snapshots.get(checkpointId));
        assertEquals(20, op2.snapshots.get(checkpointId));
        assertEquals(checkpointId, coord.getLastCompleted());
        coord.shutdown();
    }

    static class SlowOperator extends SampleOperator {
        boolean timeout = false;

        @Override
        public void snapshotState(long checkpointId) throws Exception {
            if (timeout) Thread.sleep(1000);
            super.snapshotState(checkpointId);
        }
    }

    // 测试第一次 checkpoint 成功后，第二次某个 Operator 超时，本次 checkpoint 失败并回滚。
    @Test
    void timeout_rollsBack() {
        SampleOperator fast = new SampleOperator();
        SlowOperator slow = new SlowOperator();
        fast.value = 1;
        slow.value = 2;
        CheckpointCoordinator coord = new CheckpointCoordinator(Arrays.asList(fast, slow), 200);

        coord.triggerCheckpoint();

        fast.value = 100;
        slow.value = 200;
        slow.timeout = true;

        assertThrows(CheckpointException.class, coord::triggerCheckpoint);
        assertEquals(1, fast.value);
        assertEquals(2, slow.value);
        coord.shutdown();
    }
}
