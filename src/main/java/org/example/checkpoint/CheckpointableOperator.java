package org.example.checkpoint;

/**
 * 可做 Checkpoint 的算子接口。
 */
public interface CheckpointableOperator {

    String name();

    /** 对当前状态做快照，可能耗时较长 */
    void snapshotState(long checkpointId) throws Exception;

    /** 从指定快照恢复状态 */
    void restoreState(long checkpointId) throws Exception;
}
