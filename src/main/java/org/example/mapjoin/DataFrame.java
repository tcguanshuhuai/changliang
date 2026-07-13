package org.example.mapjoin;

import java.util.*;
import java.util.function.Predicate;
import java.util.stream.StreamSupport;

/** 简化版 DataFrame：只描述计算，数据由 Env.fromCsv 创建。 */
public class DataFrame {

    private final Schema schema;
    private final Iterable<Row> rows;

    DataFrame(Schema schema, Iterable<Row> rows) {
        this.schema = schema;
        this.rows = rows;
    }

    public Schema schema() { return schema; }

    public DataFrame filter(Predicate<Row> predicate) {
        return new DataFrame(schema, () -> stream(rows).filter(predicate).iterator());
    }

    /** 小表全进 HashMap，大表 rows 仍然一行行扫。 */
    public DataFrame mapSideJoin(DataFrame small, String thisKey, String smallKey) {
        Schema rightSchema = small.schema();
        int rightKeyIdx = rightSchema.fieldIndex(smallKey);
        Map<Object, List<Row>> rightMap = new HashMap<>();
        for (Row right : small.rows) {
            rightMap.computeIfAbsent(right.get(rightKeyIdx), k -> new ArrayList<>()).add(right);
        }

        Schema leftSchema = schema();
        int leftKeyIdx = leftSchema.fieldIndex(thisKey);
        Schema outSchema = joinSchema(leftSchema, rightSchema, rightKeyIdx);

        return new DataFrame(outSchema, () -> stream(rows)
                .flatMap(left -> {
                    List<Row> rights = rightMap.get(left.get(leftKeyIdx));
                    if (rights == null) return java.util.stream.Stream.empty();
                    return rights.stream().map(right -> joinRow(left, right, rightKeyIdx, outSchema));
                })
                .iterator());
    }

    /** 扫上游一次，只保存 group 聚合结果。 */
    public DataFrame groupByCount(String countAlias, String... groupCols) {
        int[] keyIndexes = new int[groupCols.length];
        for (int i = 0; i < groupCols.length; i++) keyIndexes[i] = schema.fieldIndex(groupCols[i]);

        List<StructField> outFields = new ArrayList<>();
        for (int idx : keyIndexes) outFields.add(schema.field(idx));
        outFields.add(new StructField(countAlias, DataType.LONG));
        Schema outSchema = new Schema(outFields.toArray(new StructField[0]));

        return new DataFrame(outSchema, () -> {
            Map<List<Object>, Long> counts = new LinkedHashMap<>();
            for (Row row : rows) {
                List<Object> key = new ArrayList<>();
                for (int idx : keyIndexes) key.add(row.get(idx));
                counts.merge(key, 1L, Long::sum);
            }

            List<Row> out = new ArrayList<>();
            for (Map.Entry<List<Object>, Long> e : counts.entrySet()) {
                Object[] values = e.getKey().toArray(new Object[groupCols.length + 1]);
                values[groupCols.length] = e.getValue();
                out.add(new Row(outSchema, values));
            }
            return out.iterator();
        });
    }

    /** TopN 是 action：用大顶堆取前 n 条，直接返回结果。 */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public List<Row> topN(String col, int n) {
        int idx = schema.fieldIndex(col);
        PriorityQueue<Row> heap = new PriorityQueue<>((a, b) ->
                ((Comparable) b.get(idx)).compareTo(a.get(idx)));
        for (Row row : rows) heap.offer(row);

        List<Row> out = new ArrayList<>();
        for (int i = 0; i < n && !heap.isEmpty(); i++) {
            out.add(heap.poll());
        }
        return out;
    }





    /** show 是 action：默认打印前 10 行。 */
    public void show() {
        show(10);
    }

    /** show 是 action：遍历上游并打印前 n 行。 */
    public void show(int n) {
        int cols = schema.size();

        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < cols; i++) {
            if (i > 0) sb.append("\t");
            sb.append(schema.field(i).name);
        }
        System.out.println(sb);

        Iterator<Row> it = rows.iterator();
        int printed = 0;
        while (printed < n && it.hasNext()) {
            Row row = it.next();
            sb.setLength(0);
            for (int i = 0; i < cols; i++) {
                if (i > 0) sb.append("\t");
                sb.append(row.get(i));
            }
            System.out.println(sb);
            printed++;
        }
    }

    private static java.util.stream.Stream<Row> stream(Iterable<Row> rows) {
        return StreamSupport.stream(rows.spliterator(), false);
    }

    private static Schema joinSchema(Schema left, Schema right, int rightKeyIdx) {
        List<StructField> fields = new ArrayList<>();
        for (int i = 0; i < left.size(); i++) fields.add(left.field(i));
        for (int i = 0; i < right.size(); i++) if (i != rightKeyIdx) fields.add(right.field(i));
        return new Schema(fields.toArray(new StructField[0]));
    }

    private static Row joinRow(Row left, Row right, int rightKeyIdx, Schema outSchema) {
        if (right == null) return null;
        Object[] values = new Object[outSchema.size()];
        int p = 0;
        for (int i = 0; i < left.size(); i++) values[p++] = left.get(i);
        for (int i = 0; i < right.size(); i++) if (i != rightKeyIdx) values[p++] = right.get(i);
        return new Row(outSchema, values);
    }
}
