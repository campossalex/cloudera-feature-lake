package io.featurelake.flink.http.source;

import io.featurelake.flink.http.Pager;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

public final class HttpSplitSerializer implements SimpleVersionedSerializer<HttpSplit> {
    public static final HttpSplitSerializer INSTANCE = new HttpSplitSerializer();

    @Override
    public int getVersion() {
        return 1;
    }

    @Override
    public byte[] serialize(HttpSplit s) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            write(out, s);
        }
        return bytes.toByteArray();
    }

    @Override
    public HttpSplit deserialize(int version, byte[] data) throws IOException {
        if (version != 1) throw new IOException("unknown http-scan split version " + version);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            return read(in);
        }
    }

    static void write(DataOutputStream out, HttpSplit s) throws IOException {
        str(out, s.cursor);
        out.writeBoolean(s.inRun);
        str(out, s.runStart);
        str(out, s.runMax);
        str(out, s.page.nextUrl);
        str(out, s.page.token);
        out.writeLong(s.page.position);
        out.writeInt(s.page.pages);
        out.writeLong(s.page.records);
        out.writeLong(s.nextRunAt);
    }

    static HttpSplit read(DataInputStream in) throws IOException {
        HttpSplit s = new HttpSplit();
        s.cursor = str(in);
        s.inRun = in.readBoolean();
        s.runStart = str(in);
        s.runMax = str(in);
        s.page = new Pager.PageState();
        s.page.nextUrl = str(in);
        s.page.token = str(in);
        s.page.position = in.readLong();
        s.page.pages = in.readInt();
        s.page.records = in.readLong();
        s.nextRunAt = in.readLong();
        return s;
    }

    private static void str(DataOutputStream out, String v) throws IOException {
        out.writeBoolean(v != null);
        if (v != null) out.writeUTF(v);
    }

    private static String str(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readUTF() : null;
    }
}
