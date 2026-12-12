package io.featurelake.flink.http;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RowConverterTest {
    @Test
    void pathsAndCasts() throws Exception {
        RowType t = (RowType) DataTypes.ROW(
                DataTypes.FIELD("id", DataTypes.STRING()),
                DataTypes.FIELD("tier", DataTypes.STRING()),
                DataTypes.FIELD("n", DataTypes.BIGINT()),
                DataTypes.FIELD("amount", DataTypes.DECIMAL(10, 2)),
                DataTypes.FIELD("vip", DataTypes.BOOLEAN()),
                DataTypes.FIELD("ts", DataTypes.TIMESTAMP(3)),
                DataTypes.FIELD("sf_ts", DataTypes.TIMESTAMP(3)),
                DataTypes.FIELD("epoch", DataTypes.TIMESTAMP_LTZ(3)),
                DataTypes.FIELD("day", DataTypes.DATE()),
                DataTypes.FIELD("tags", DataTypes.STRING()),
                DataTypes.FIELD("bad", DataTypes.INT()),
                DataTypes.FIELD("missing", DataTypes.STRING())).getLogicalType();
        HttpScanConfig c = new HttpScanConfig();
        c.columnPaths.put("tier", "properties.tier");
        c.columnPaths.put("sf_ts", "SystemModstamp");
        c.columnPaths.put("tags", "properties.tags");
        c.columnPaths.put("day", "properties.birth");
        RowData r = new RowConverter(t, c).convert(new ObjectMapper().readTree(
                "{\"id\":\"a\",\"n\":\"42\",\"amount\":12.345,\"vip\":\"true\",\"ts\":\"2024-05-01T10:00:00.250Z\","
                + "\"SystemModstamp\":\"2024-05-01T10:00:00.000+0000\",\"epoch\":1714557600000,"
                + "\"properties\":{\"tier\":\"GOLD\",\"tags\":[\"x\",\"y\"],\"birth\":\"1990-02-03\"},\"bad\":\"x\"}"));
        assertEquals("a", r.getString(0).toString());
        assertEquals("GOLD", r.getString(1).toString());
        assertEquals(42L, r.getLong(2));
        assertEquals("12.35", r.getDecimal(3, 10, 2).toBigDecimal().toPlainString());
        assertTrue(r.getBoolean(4));
        assertEquals(Instant.parse("2024-05-01T10:00:00.250Z").toEpochMilli(), r.getTimestamp(5, 3).getMillisecond());
        assertEquals(Instant.parse("2024-05-01T10:00:00Z").toEpochMilli(), r.getTimestamp(6, 3).getMillisecond());
        assertEquals(1714557600000L, r.getTimestamp(7, 3).getMillisecond());
        assertEquals(java.time.LocalDate.parse("1990-02-03").toEpochDay(), r.getInt(8));
        assertEquals("[\"x\",\"y\"]", r.getString(9).toString());
        assertTrue(r.isNullAt(10));
        assertTrue(r.isNullAt(11));
    }

    @Test
    void rejectsUnsupportedTypes() {
        RowType t = (RowType) DataTypes.ROW(DataTypes.FIELD("arr", DataTypes.ARRAY(DataTypes.STRING()))).getLogicalType();
        assertThrows(IllegalArgumentException.class, () -> new RowConverter(t, new HttpScanConfig()));
    }

    @Test
    void cursorsCompareAndFormat() {
        assertEquals("1000", Cursors.max(HttpScanConfig.CursorType.TIMESTAMP, "999", "1000"));
        assertEquals("b", Cursors.max(HttpScanConfig.CursorType.STRING, "a", "b"));
        assertNull(Cursors.of(HttpScanConfig.CursorType.TIMESTAMP, "not a date"));
        assertEquals(Long.toString(1700000000000L), Cursors.of(HttpScanConfig.CursorType.TIMESTAMP, "1700000000"));
        HttpScanConfig c = new HttpScanConfig();
        c.initial = "2024-01-01T00:00:00Z";
        assertEquals("2024-01-01T00:00:00Z", Cursors.placeholders(c, null).get("since"));
        c.overlap = java.time.Duration.ofSeconds(60);
        String cur = Long.toString(Instant.parse("2024-01-01T01:00:00Z").toEpochMilli());
        assertEquals("2024-01-01T00:59:00Z", Cursors.placeholders(c, cur).get("since"));
        assertEquals("2024-01-01T00:59:00.000Z", Cursors.placeholders(c, cur).get("since_iso_ms"));
    }
}
