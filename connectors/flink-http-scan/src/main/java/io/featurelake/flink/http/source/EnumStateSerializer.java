package io.featurelake.flink.http.source;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public final class EnumStateSerializer implements SimpleVersionedSerializer<List<HttpSplit>> {
    @Override
    public int getVersion() {
        return 1;
    }

    @Override
    public byte[] serialize(List<HttpSplit> splits) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(splits.size());
            for (HttpSplit s : splits) HttpSplitSerializer.write(out, s);
        }
        return bytes.toByteArray();
    }

    @Override
    public List<HttpSplit> deserialize(int version, byte[] data) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            int n = in.readInt();
            List<HttpSplit> out = new ArrayList<>(n);
            for (int i = 0; i < n; i++) out.add(HttpSplitSerializer.read(in));
            return out;
        }
    }
}
