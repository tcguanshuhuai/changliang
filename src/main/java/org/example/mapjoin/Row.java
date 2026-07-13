package org.example.mapjoin;

/** 一行数据，类似 Spark Row */
public class Row {

    private final Schema schema;
    private final Object[] values;

    public Row(Schema schema, Object... values) {
        this.schema = schema;
        this.values = values;
    }

    public Object get(int i)              { return values[i]; }
    public Object get(String field)       { return values[schema.fieldIndex(field)]; }
    public String getString(String field) { return (String) get(field); }
    public long   getLong(String field)   { return ((Number) get(field)).longValue(); }

    public int    size()                  { return values.length; }
    public Schema schema()               { return schema; }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.length; i++) {
            if (i > 0) sb.append(", ");
            sb.append(schema.field(i).name).append("=").append(values[i]);
        }
        return sb.append("]").toString();
    }
}
