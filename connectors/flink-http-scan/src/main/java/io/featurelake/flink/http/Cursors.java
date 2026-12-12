package io.featurelake.flink.http;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;

/**
 * The incremental cursor: the high-water mark of a field over the records read so far, kept
 * as a string in the checkpoint. Timestamps are kept as epoch milliseconds, numbers as plain
 * decimals, strings as they are (compared lexicographically).
 */
public final class Cursors {
    private Cursors() {}

    // 2024-01-01T00:00:00Z, ...00.123+01:00, ...00.000+0000 (Salesforce), 2024-01-01 00:00:00
    private static final DateTimeFormatter LENIENT = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd['T'][' ']HH:mm[:ss]")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .optionalStart().appendOffset("+HH:MM", "Z").optionalEnd()
            .optionalStart().appendOffset("+HHMM", "Z").optionalEnd()
            .optionalStart().appendOffset("+HH", "Z").optionalEnd()
            .toFormatter();

    /** Epoch milliseconds of a timestamp value: ISO-8601 text, a date, or epoch seconds/millis. */
    public static Long epochMillis(String v) {
        if (v == null || v.isBlank()) return null;
        String s = v.trim();
        if (s.matches("-?\\d+(\\.\\d+)?")) {
            double d = Double.parseDouble(s);
            return Math.abs(d) < 1e11 ? (long) (d * 1000) : (long) d;   // seconds, or millis
        }
        try {
            return Instant.parse(s).toEpochMilli();
        } catch (RuntimeException ignored) { }
        try {
            var t = LENIENT.parseBest(s, OffsetDateTime::from, LocalDateTime::from);
            if (t instanceof OffsetDateTime) return ((OffsetDateTime) t).toInstant().toEpochMilli();
            return ((LocalDateTime) t).toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (RuntimeException ignored) { }
        try {
            return LocalDate.parse(s.substring(0, Math.min(10, s.length()))).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** A record's field value as a cursor, or null when it is missing or unreadable. */
    public static String of(HttpScanConfig.CursorType type, String v) {
        if (v == null || v.isBlank()) return null;
        switch (type) {
            case TIMESTAMP:
                Long ms = epochMillis(v);
                return ms == null ? null : Long.toString(ms);
            case NUMBER:
                try {
                    return new BigDecimal(v.trim()).toPlainString();
                } catch (NumberFormatException e) {
                    return null;
                }
            default:
                return v;
        }
    }

    /** The larger of two cursors; either may be null. */
    public static String max(HttpScanConfig.CursorType type, String a, String b) {
        if (a == null) return b;
        if (b == null) return a;
        int c = type == HttpScanConfig.CursorType.STRING ? a.compareTo(b)
                : new BigDecimal(a).compareTo(new BigDecimal(b));
        return c >= 0 ? a : b;
    }

    /** The placeholders of a run's request: {since} and its variants, from the cursor
     *  (or the initial value) minus the overlap. Empty strings when there is neither. */
    public static Map<String, String> placeholders(HttpScanConfig cfg, String cursor) {
        Map<String, String> m = new HashMap<>();
        String c = cursor != null ? cursor : (cfg.initial != null ? of(cfg.cursorType, cfg.initial) : null);
        if (cfg.cursorType == HttpScanConfig.CursorType.TIMESTAMP) {
            long ms = (c == null ? 0L : Long.parseLong(c)) - (cursor == null ? 0L : cfg.overlap.toMillis());
            Instant t = Instant.ofEpochMilli(Math.max(0L, ms));
            m.put("since", DateTimeFormatter.ISO_INSTANT.format(t.truncatedTo(ChronoUnit.SECONDS)));
            m.put("since_iso_ms", DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC).format(t));
            m.put("since_ms", Long.toString(t.toEpochMilli()));
            m.put("since_s", Long.toString(t.getEpochSecond()));
        } else {
            String v = c == null ? "" : c;
            m.put("since", v);
            m.put("since_iso_ms", v);
            m.put("since_ms", v);
            m.put("since_s", v);
        }
        return m;
    }

    public static String fill(String template, Map<String, String> ph) {
        if (template == null) return null;
        String out = template;
        for (Map.Entry<String, String> e : ph.entrySet()) out = out.replace("{" + e.getKey() + "}", e.getValue());
        return out;
    }
}
