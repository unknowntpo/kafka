/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Parses the JSON-like text that Load writes, {"name":"value","name":"value",... , cut off at the size of the record. Each
 * name and each value becomes a String, as with a JSON library that builds an object.
 */
public class FieldsDeserializer extends Timed<FieldsDeserializer.Fields> {
    static final class Fields {
        byte[] extra;
        final List<String> names = new ArrayList<>(), values = new ArrayList<>();

        /** What the application does: it reads every name and every value once. */
        long check() {
            if (names.isEmpty() || names.size() - values.size() > 1) throw new IllegalStateException("wrong fields");
            long h = names.size();
            for (String s : names) h = Bench.mix(h, s.hashCode());
            for (String s : values) h = Bench.mix(h, s.hashCode());
            return h;
        }
    }

    /** Bytes that each result has in addition: a result that is much larger than its record. */
    static final int EXTRA = Integer.getInteger("bench.extra", 0);

    @Override
    public Fields deserialize(String topic, byte[] data) {
        Fields fields = parse(data);
        if (EXTRA > 0) fields.extra = new byte[EXTRA];
        return fields;
    }

    static Fields parse(byte[] data) {
        if (data[0] != '{') throw new IllegalArgumentException("not an object");
        Fields fields = new Fields();
        boolean name = true;
        int i = 1;
        while (i < data.length && data[i] == '"') {
            int from = ++i;
            while (i < data.length && data[i] != '"') i++;
            (name ? fields.names : fields.values).add(new String(data, from, i - from, StandardCharsets.UTF_8));
            if (i + 1 < data.length && data[i + 1] != (name ? ':' : ',')) throw new IllegalArgumentException("no separator at " + i);
            i += 2;
            name = !name;
        }
        return fields;
    }
}
