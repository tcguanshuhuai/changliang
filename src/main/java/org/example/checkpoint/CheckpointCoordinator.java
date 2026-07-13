package org.example.checkpoint;

import java.util.*;
import java.util.concurrent.*;

/**
 * 简化版 CheckpointCoordinator。
 * 所有 Operator 都 snapshot 成功，才算本次 checkpoint 成功；
 * 任意 Operator 超时或失败，就取消本次 checkpoint，并回滚到上一次成功快照。
 */
public class CheckpointCoordinator {

    private final List<CheckpointableOperator> operators;
    private final long timeoutMs;
    private final ExecutorService pool = Executors.newCachedThreadPool();

    private long nextCheckpointId = 1;
    private long lastCompleted = -1;

    public CheckpointCoordinator(List<CheckpointableOperator> operators, long timeoutMs) {
        this.operators = operators;
        this.timeoutMs = timeoutMs;
    }

    public long triggerCheckpoint() {
        long checkpointId = nextCheckpointId++;
        List<Future<?>> futures = new ArrayList<>();

        // 发送 barrier：让每个 Operator 对同一个 checkpointId 做 snapshot。
        for (CheckpointableOperator op : operators) {
            futures.add(pool.submit(() -> {
                op.snapshotState(checkpointId);
                return null;
            }));
        }

        try {
            // barrier 对齐：必须等所有 Operator 的 snapshot 都完成。
            for (Future<?> future : futures) {
                future.get(timeoutMs, TimeUnit.MILLISECONDS);
            }
            lastCompleted = checkpointId;
            return checkpointId;
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            for (Future<?> future : futures) future.cancel(true);
            rollback();
            throw new CheckpointException("checkpoint failed", e);
        }
    }

    private void rollback() {
        if (lastCompleted < 0) return;
        try {
            for (CheckpointableOperator op : operators) {
                op.restoreState(lastCompleted);
            }
        } catch (Exception e) {
            throw new CheckpointException("rollback failed", e);
        }
    }

    public long getLastCompleted() { return lastCompleted; }

    public void shutdown() { pool.shutdownNow(); }
}
