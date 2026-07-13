package org.example.mapjoin;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** DataFrame 的创建入口。 */
public class Env {

    /** 第一行是 schema；创建时只读 header，数据行迭代时才 readLine。 */
    public static DataFrame fromCsv(BufferedReader reader) throws IOException {
        String header = reader.readLine();
        if (header == null) throw new IllegalArgumentException("csv header is required");

        String[] names = header.split(",", -1);
        StructField[] fields = new StructField[names.length];
        for (int i = 0; i < names.length; i++) {
            fields[i] = new StructField(names[i].trim(), DataType.STRING);
        }
        Schema schema = new Schema(fields);

        return new DataFrame(schema, () -> new Iterator<Row>() {
            private Row next;
            private boolean loaded;
            private boolean done;

            @Override
            public boolean hasNext() {
                if (loaded) return true;
                if (done) return false;

                try {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.trim().isEmpty()) continue;
                        String[] parts = line.split(",", schema.size());
                        if (parts.length < schema.size()) continue;

                        Object[] values = new Object[schema.size()];
                        for (int i = 0; i < schema.size(); i++) {
                            values[i] = parts[i].trim();
                        }
                        next = new Row(schema, values);
                        loaded = true;
                        return true;
                    }
                    done = true;
                    return false;
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public Row next() {
                if (!hasNext()) throw new NoSuchElementException();
                loaded = false;
                return next;
            }
        });
    }
}
