/*
 * # DagScheduler — DAG 拓扑调度
 *
 * ## 设计思路
 *
 * 当前实现是：Kahn 算法用于环检测；真正执行时只提交入度为 0 的节点。
 *
 * 1. 根据 dag 构建反向邻接表（节点 -> 后继节点列表）
 * 2. 用 Kahn 算法检查是否存在环
 * 3. 为每个节点维护 AtomicInteger 入度
 * 4. 初始只提交入度为 0 的节点到 Executor
 * 5. 节点执行完成后，让所有后继节点入度减 1
 * 6. 某个后继入度减到 0 时，才提交该后继节点
 *
 *        A            A 入度为 0，先提交
 *       / \           B/C 等 A 完成后入度变为 0，再提交
 *      B   C          D 等 B/C 都完成后入度变为 0，再提交
 *       \ /
 *        D
 *
 * 失败处理：任务抛异常时，通过 BFS 标记所有下游为 cancelled，并给这些不会执行的下游节点补 allDone.countDown()；失败节点线程内重新抛出异常。
 *
 * ## API
 *
 * // 定义 DAG：节点名 -> 依赖列表
 * Map<String, List<String>> dag = new HashMap<>();
 * dag.put("A", Collections.emptyList());
 * dag.put("B", Collections.singletonList("A"));
 * dag.put("C", Collections.singletonList("A"));
 * dag.put("D", Arrays.asList("B", "C"));
 *
 * // 定义每个节点的任务逻辑
 * Map<String, Runnable> tasks = new HashMap<>();
 * tasks.put("A", () -> System.out.println("run A"));
 * tasks.put("B", () -> System.out.println("run B"));
 * tasks.put("C", () -> System.out.println("run C"));
 * tasks.put("D", () -> System.out.println("run D"));
 *
 * // 执行：A 先跑，B、C 并行，D 最后
 * new DagScheduler(tasks).execute(dag, Executors.newFixedThreadPool(4));
 *
 * ## 异常行为
 *
 * | 场景 | 行为 |
 * |------|------|
 * | DAG 有环        | 抛 IllegalArgumentException("DAG contains a cycle") |
 * | 某节点任务抛异常 | 标记下游 cancelled，下游节点不提交执行，并在失败节点线程内抛出异常 |
 * | 线程被中断       | 恢复中断标志 |
 *
 * ## 测试覆盖
 *
 * | 测试 | 验证点 |
 * |------|--------|
 * | diamond                  | 菱形 DAG 拓扑序验证 |
 * | failureCancelsDownstream | 节点失败后下游不执行 |
 * | cycleThrows              | 环检测抛异常 |
 */
package org.example.scheduler;

import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class DagSchedulerTest {

    /*
     * dag.put("A", Collections.emptyList());
     * dag.put("B", Collections.singletonList("A"));
     * dag.put("C", Collections.singletonList("A"));
     * dag.put("D", Arrays.asList("B", "C"));
     *
     * 表示：
     * A 没有依赖，可以直接执行
     * B 依赖 A，A 执行完 B 才能执行
     * C 依赖 A，A 执行完 C 才能执行
     * D 依赖 B 和 C，B/C 都执行完 D 才能执行
     *
     * 图形就是：
     *     A
     *    / \
     *   B   C
     *    \ /
     *     D
     */
    @Test
    void diamond() {
        Map<String, List<String>> dag = new LinkedHashMap<>();
        dag.put("A", Collections.emptyList());
        dag.put("B", Collections.singletonList("A"));
        dag.put("C", Collections.singletonList("A"));
        dag.put("D", Arrays.asList("B", "C"));

        List<String> order = Collections.synchronizedList(new ArrayList<>());
        Map<String, Runnable> tasks = new HashMap<>();
        dag.keySet().forEach(n -> tasks.put(n, () -> order.add(n)));

        new DagScheduler(tasks).execute(dag, Executors.newFixedThreadPool(4));

        assertTrue(order.indexOf("A") < order.indexOf("B"));
        assertTrue(order.indexOf("A") < order.indexOf("C"));
        assertTrue(order.indexOf("B") < order.indexOf("D"));
        assertTrue(order.indexOf("C") < order.indexOf("D"));
    }

    /*
     * 测试节点失败后的取消逻辑。
     *
     * DAG 结构：
     * A -> B
     * C
     *
     * A 执行时抛异常，所以依赖 A 的 B 属于下游节点，应该被取消，不会提交到线程池执行。
     * C 和 A/B 没有依赖关系，是无关节点，仍然可以正常执行。
     *
     * bRan == 0：证明 B 没有执行。
     * cRan == 1：证明无关节点 C 不受 A 失败影响。
     */
    @Test
    void failureCancelsDownstream() {
        Map<String, List<String>> dag = new LinkedHashMap<>();
        dag.put("A", Collections.emptyList());
        dag.put("B", Collections.singletonList("A"));
        dag.put("C", Collections.emptyList());

        AtomicInteger bRan = new AtomicInteger();
        AtomicInteger cRan = new AtomicInteger();
        Map<String, Runnable> tasks = new HashMap<>();
        tasks.put("A", () -> { throw new RuntimeException("boom"); });
        tasks.put("B", () -> bRan.incrementAndGet());
        tasks.put("C", () -> cRan.incrementAndGet());

        new DagScheduler(tasks).execute(dag, Executors.newFixedThreadPool(3));

        assertEquals(0, bRan.get());
        assertEquals(1, cRan.get());
    }

    // 测试输入不是 DAG 时，也就是存在环依赖时，调度器直接拒绝执行。
    @Test
    void cycleThrows() {
        Map<String, List<String>> dag = new HashMap<>();
        dag.put("A", Collections.singletonList("B"));
        dag.put("B", Collections.singletonList("A"));

        Map<String, Runnable> tasks = new HashMap<>();
        tasks.put("A", () -> {});
        tasks.put("B", () -> {});

        assertThrows(IllegalArgumentException.class,
                () -> new DagScheduler(tasks).execute(dag, Executors.newSingleThreadExecutor()));
    }
}
