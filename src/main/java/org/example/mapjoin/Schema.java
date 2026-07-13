package org.example.mapjoin;

/** 表结构定义，类似 Spark StructType */
public class Schema {

    private final StructField[] fields;

    public Schema(StructField... fields) {
        this.fields = fields;
    }

    public int         size()        { return fields.length; }
    public StructField field(int i)  { return fields[i]; }

    public int fieldIndex(String name) {
        for (int i = 0; i < fields.length; i++)
            if (fields[i].name.equals(name)) return i;
        throw new IllegalArgumentException("No field: " + name);
    }
}
