package org.example.scheduler;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 轻量 DAG 调度器。
 * 只有入度为 0 的节点才提交执行；节点完成后推动后继入度减 1。
 */
public class DagScheduler {

    private final Map<String, Runnable> tasks;

    public DagScheduler(Map<String, Runnable> tasks) { this.tasks = tasks; }

    public void execute(Map<String, List<String>> dag, Executor executor) {
        if (dag.isEmpty()) return;

        // 反向邻接表 downstream: 当前节点 -> 依赖当前节点的后继节点
        Map<String, List<String>> downstream = new HashMap<>();
        for (String node : dag.keySet()) downstream.put(node, new ArrayList<>());
        for (Map.Entry<String, List<String>> e : dag.entrySet()) {
            for (String dep : e.getValue()) downstream.get(dep).add(e.getKey());
        }

        // 环检测
        Map<String, Integer> deg = new HashMap<>();
        for (String node : dag.keySet()) deg.put(node, dag.get(node).size());
        Queue<String> q = new LinkedList<>();
        for (Map.Entry<String, Integer> e : deg.entrySet()) if (e.getValue() == 0) q.add(e.getKey());
        int cnt = 0;
        while (!q.isEmpty()) {
            String node = q.poll();
            cnt++;
            for (String child : downstream.get(node)) {
                deg.put(child, deg.get(child) - 1);
                if (deg.get(child) == 0) q.add(child);
            }
        }
        if (cnt != dag.size()) throw new IllegalArgumentException("DAG contains a cycle");

        Map<String, AtomicInteger> indegree = new HashMap<>();
        for (String node : dag.keySet()) indegree.put(node, new AtomicInteger(dag.get(node).size()));

        CountDownLatch allDone = new CountDownLatch(dag.size());
        Set<String> cancelled = ConcurrentHashMap.newKeySet();

        for (String node : dag.keySet()) {
            if (indegree.get(node).get() == 0) submit(node, executor, downstream, indegree, cancelled, allDone);
        }

        try { allDone.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private void submit(String node, Executor executor,
                        Map<String, List<String>> downstream,
                        Map<String, AtomicInteger> indegree,
                        Set<String> cancelled,
                        CountDownLatch allDone) {
        executor.execute(() -> {
            try {
                tasks.get(node).run();

                for (String child : downstream.get(node)) {
                    if (indegree.get(child).decrementAndGet() == 0) {
                        submit(child, executor, downstream, indegree, cancelled, allDone);
                    }
                }
            } catch (RuntimeException ex) {
                cancelDownstream(node, downstream, cancelled, allDone);
                throw ex;
            } finally {
                allDone.countDown();
            }
        });
    }

    /** BFS 取消所有下游节点；这些节点不会再提交执行。 */
    private void cancelDownstream(String node, Map<String, List<String>> downstream,
                                  Set<String> cancelled, CountDownLatch allDone) {
        Queue<String> queue = new LinkedList<>(downstream.get(node));
        while (!queue.isEmpty()) {
            String n = queue.poll();
            if (!cancelled.add(n)) continue;
            allDone.countDown();
            queue.addAll(downstream.get(n));
        }
    }
}
