package org.example.checkpoint;

import java.util.HashMap;
import java.util.Map;

/**
 * 用 value 表示状态，用 snapshots 保存 checkpoint。
 */
public class SampleOperator implements CheckpointableOperator {
    public int value;
    public final Map<Long, Integer> snapshots = new HashMap<>();

    @Override
    public String name() { return "sample"; }

    @Override
    public void snapshotState(long checkpointId) throws Exception {
        snapshots.put(checkpointId, value);
    }

    @Override
    public void restoreState(long checkpointId) {
        value = snapshots.get(checkpointId);
    }
}
