package io.featurelake.flink.http;

import io.featurelake.flink.http.source.HttpScanSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HttpScanITCase {
    static final Map<String, Integer> SINK = new ConcurrentHashMap<>();     // id -> times received
    static final AtomicInteger PASSED = new AtomicInteger();
    static final AtomicBoolean FAILED_ONCE = new AtomicBoolean();

    /** Fails the job once, after 25 records, i.e. in the middle of a paginated run. */
    static final class FailOnce extends RichMapFunction<RowData, String> {
        @Override
        public String map(RowData r) {
            if (PASSED.incrementAndGet() == 25 && FAILED_ONCE.compareAndSet(false, true)) {
                throw new RuntimeException("injected failure mid-pagination");
            }
            return r.getString(0).toString();
        }
    }

    static final class Collect implements SinkFunction<String> {
        @Override
        public void invoke(String id, Context ctx) {
            SINK.merge(id, 1, Integer::sum);
        }
    }

    @Test
    void resumesMidPaginationFromTheCheckpoint() throws Exception {
        SINK.clear();
        PASSED.set(0);
        FAILED_ONCE.set(false);
        try (FakeApi api = new FakeApi(120)) {
            api.delayMs = 120;                     // slow pages, so checkpoints land between them
            HttpScanConfig c = new HttpScanConfig();
            c.url = api.url("/cursor");
            c.method = "POST";
            c.body = "{\"since_ms\": \"{since_ms}\"}";
            c.recordsPath = "results";
            c.pagination = HttpScanConfig.Pagination.CURSOR;
            c.cursorPath = "paging.next.after";
            c.cursorParam = "body:after";
            c.incrementalField = "updatedAt";
            c.interval = Duration.ofMinutes(10);   // one run only, so every receipt is from the failover
            RowType t = (RowType) DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING())).getLogicalType();

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            env.enableCheckpointing(50);
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 200));
            env.fromSource(new HttpScanSource(c, t), WatermarkStrategy.noWatermarks(), "http", InternalTypeInfo.of(t))
                    .map(new FailOnce()).addSink(new Collect());
            JobClient job = env.executeAsync("http-scan failover");
            long deadline = System.currentTimeMillis() + 60_000;
            while (SINK.size() < 120 && System.currentTimeMillis() < deadline) Thread.sleep(100);
            Thread.sleep(500);                     // nothing more should arrive
            job.cancel().get();

            assertTrue(FAILED_ONCE.get(), "the failure was injected");
            assertEquals(120, SINK.size(), "every record arrived: " + SINK.keySet());
            int dupes = SINK.values().stream().mapToInt(n -> n - 1).sum();
            // At most the pages after the last checkpoint are read again (12 pages of 10 here);
            // a restart from scratch would re-read all 25 records before the failure, and more.
            assertTrue(dupes < 25, "re-read after restore: " + dupes);
            assertTrue(api.hits.get() < 12 + 6, "requests: " + api.hits.get());
        }
    }

    @Test
    void sqlConnectorEndToEnd() throws Exception {
        try (FakeApi api = new FakeApi(23)) {
            TableEnvironment tenv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
            tenv.executeSql("CREATE TABLE contacts (id STRING, n BIGINT, tier STRING, updated_at TIMESTAMP(3)) WITH ("
                    + "'connector' = 'http-scan', 'url' = '" + api.url("/offset") + "', 'param.limit' = '10',"
                    + "'param.since_ms' = '{since_ms}', 'pagination.type' = 'offset', 'pagination.offset.param' = 'query:offset',"
                    + "'pagination.limit' = '10', 'incremental.field' = 'updatedAt', 'interval' = '1 h',"
                    + "'json.path.tier' = 'properties.tier', 'json.path.updated_at' = 'updatedAt')");
            TableResult r = tenv.executeSql("SELECT id, n, tier, updated_at FROM contacts");
            Set<String> got = new HashSet<>();
            try (CloseableIterator<Row> it = r.collect()) {
                while (got.size() < 23 && it.hasNext()) {
                    Row row = it.next();
                    got.add(row.getField(0) + "/" + row.getField(2));
                    assertTrue(row.getField(3) != null, "updated_at parsed");
                }
            }
            assertEquals(23, got.size());
            assertTrue(got.contains("r7/T1"), got.toString());
        }
    }

    @Test
    void sqlConnectorRejectsAnIncompleteDefinition() {
        TableEnvironment tenv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tenv.executeSql("CREATE TABLE t (id STRING) WITH ('connector' = 'http-scan', 'url' = 'http://x',"
                + "'pagination.type' = 'cursor', 'pagination.cursor.path' = 'next')");
        Exception e = org.junit.jupiter.api.Assertions.assertThrows(Exception.class, () -> tenv.executeSql("SELECT * FROM t"));
        String msg = String.valueOf(e.getMessage()) + " " + (e.getCause() == null ? "" : e.getCause().getMessage());
        assertTrue(msg.contains("pagination.cursor.param") || causeChain(e).contains("pagination.cursor.param"), msg);
    }

    static String causeChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) sb.append(c.getMessage()).append(" | ");
        return sb.toString();
    }
}
