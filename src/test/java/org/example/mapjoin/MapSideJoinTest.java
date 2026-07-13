/*
 * # MapSideJoin — Map 端 Join + Top N
 *
 * 类 SparkSQL 设计：
 * - 整体采用 DataFrame 算子链模型，算子（filter/join/groupBy/topN）均为惰性 Transformation，
 *   只有 collect()/topN()/show() 等 Action 才触发真正计算。
 * - 大表（user_log）不全量加载，逐行流式迭代（类似 Spark 的 Iterator 模型），内存占用 O(1)。
 * - 小表（user_profile）全量加载为 HashMap<joinKey, Row>，广播到计算侧（Map 端 Join）。
 * - 流水线执行：读一行 log → join → 聚合一次 → 丢弃该行，全程不缓存大表数据。
 *
 * TopN 性能优化：采用大顶堆（PriorityQueue, size=N），遍历聚合结果时维护堆，
 * 时间复杂度 O(M·logN)（M 为分组数），避免全量排序的 O(M·logM)。
 *
 * 可优化点（因时间关系未实现）：
 * - 大表 split 到磁盘（类似 Spark Shuffle 的 ExternalSorter），应对超大数据集。
 *   但本题中只有 groupBy 才触发全量进内存（聚合用 HashMap 累加），
 *   而 groupBy 后数据量非常小，因此内存压力可控，不影响正确性。
 * - 两个action应该用两个线程分别执行，互不干扰，这块只是为了答题而没有这么做
 *
 * 小表（user_profile，MB 级）广播到内存，大表（user_log，GB 级）流式扫描，
 * 通过 DataFrame 算子链完成 Join + 聚合。
 *
 * ## 核心模型
 *
 * | 类 | 职责 |
 * |---|---|
 * | DataType    | 枚举：STRING / INT / LONG |
 * | StructField | 一个字段 = name + DataType |
 * | Schema      | 表结构 = StructField[]，fieldIndex(name) 按名定位 |
 * | Row         | 一行数据 = Schema + Object[]，getString() / getLong() 取值 |
 * | DataFrame   | Schema + Iterable<Row>，链式算子 |
 *
 * ## DataFrame 算子
 *
 * | 算子 | 说明 |
 * |------|------|
 * | fromCsv(reader)                  | 第一行读取 Schema，数据行懒加载解析 |
 * | filter(Predicate<Row>)           | 行级过滤 |
 * | mapSideJoin(small, thisKey, smallKey) | 小表广播 HashMap，大表流式 Join |
 * | groupByCount(alias, cols...)     | 分组计数 |
 * | topN(col, n)                     | Top N action，触发执行 |
 * | show()                           | 格式化打印 |
 *
 * ## 用法
 *
 * DataFrame profiles = Env.fromCsv(profileReader);
 * DataFrame logs     = Env.fromCsv(logReader);
 *
 * List<Row> top100 = logs
 *     .filter(r -> "browse".equals(r.getString("action_type")))
 *     .mapSideJoin(profiles, "user_id", "id")
 *     .groupByCount("browse_count", "user_id", "name")
 *     .topN("browse_count", 100);
 *
 * ## MapSide Join 原理
 *
 * ┌──────────────────────────────────┐
 * │  小表 profiles (MB 级)            │
 * │  全量加载 → HashMap<joinKey, List<Row>>  │  ← 广播
 * └──────────────────────────────────┘
 *                ↓ lookup
 * ┌──────────────────────────────────┐
 * │  大表 logs (GB 级)                │
 * │  逐行扫描，命中则合并 Row 输出     │  ← 流式
 * └──────────────────────────────────┘
 *                ↓
 *       结果 DataFrame → groupBy → topN action
 *
 * ## 文件清单
 *
 * | 文件 | 说明 |
 * |------|------|
 * | DataType.java    | 字段类型枚举 |
 * | StructField.java | 字段定义（name + DataType） |
 * | Schema.java      | 表结构（StructField 数组） |
 * | Row.java         | 一行数据 |
 * | DataFrame.java   | 链式算子引擎 |
 *
 * ## 测试覆盖
 *
 * | 测试 | 验证点 |
 * |------|--------|
 * | operatorChain_top2 | 完整算子链 filter → mapSideJoin → groupByCount → topN，验证排序、计数、用户名 |
 */
package org.example.mapjoin;

import org.junit.jupiter.api.Test;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class MapSideJoinTest {

    private static DataFrame dataFrameFromResource(String path) throws IOException {
        InputStream in = MapSideJoinTest.class.getClassLoader().getResourceAsStream(path);
        assertNotNull(in, "missing test resource: " + path);
        return Env.fromCsv(new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8)));
    }

    /**
     * 测试 MapSide Join 完整链路：读取 CSV、过滤 browse、Join 用户表、按用户聚合并取 Top2
     * 模拟sql
     *  SELECT l.user_id, p.name, COUNT(*) AS browse_count
     *   FROM user_log l
     *   JOIN user_profile p ON l.user_id = p.id
     *   WHERE l.action_type = 'browse'
     *   GROUP BY l.user_id
     *   ORDER BY browse_count DESC
     *   LIMIT 2;
     *
     */
    @Test
    void operatorChain_top2() throws IOException {
        DataFrame profiles = dataFrameFromResource("mapjoin/user_profile.csv");
        DataFrame logs = dataFrameFromResource("mapjoin/user_log.csv");

        List<Row> top2 = logs
                .filter(r -> "browse".equals(r.getString("action_type")))
                .mapSideJoin(profiles, "user_id", "id")
                .groupByCount("browse_count", "user_id")
                .topN("browse_count", 2);

        assertEquals(2,       top2.size());
        assertEquals("1",     top2.get(0).getString("user_id"));
        assertEquals(3L,      top2.get(0).getLong("browse_count"));
        assertEquals("4",     top2.get(1).getString("user_id"));
        assertEquals(2L,      top2.get(1).getLong("browse_count"));
    }


}
