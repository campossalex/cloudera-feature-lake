package io.featurelake.flink.http;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * One API record to one row: each column is read at its JSON path and cast to its type. A
 * value that cannot be cast is null, as with the JSON format's ignore-parse-errors.
 */
public final class RowConverter implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final Set<LogicalTypeRoot> SUPPORTED = EnumSet.of(
            LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR, LogicalTypeRoot.BOOLEAN,
            LogicalTypeRoot.TINYINT, LogicalTypeRoot.SMALLINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.BIGINT,
            LogicalTypeRoot.FLOAT, LogicalTypeRoot.DOUBLE, LogicalTypeRoot.DECIMAL, LogicalTypeRoot.DATE,
            LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

    private final String[] paths;
    private final LogicalType[] types;

    public RowConverter(RowType rowType, HttpScanConfig cfg) {
        List<RowType.RowField> fields = rowType.getFields();
        paths = new String[fields.size()];
        types = new LogicalType[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            paths[i] = cfg.pathOf(fields.get(i).getName());
            types[i] = fields.get(i).getType();
            if (!SUPPORTED.contains(types[i].getTypeRoot())) {
                throw new IllegalArgumentException("column " + fields.get(i).getName() + ": type " + types[i]
                        + " is not supported by http-scan (use STRING for nested values: they arrive as JSON text)");
            }
        }
    }

    public RowData convert(JsonNode record) {
        GenericRowData row = new GenericRowData(paths.length);
        for (int i = 0; i < paths.length; i++) {
            row.setField(i, value(JsonPaths.get(record, paths[i]), types[i]));
        }
        return row;
    }

    static Object value(JsonNode n, LogicalType t) {
        if (n == null || n.isNull() || n.isMissingNode()) return null;
        String text = n.isContainerNode() ? n.toString() : n.asText();
        try {
            switch (t.getTypeRoot()) {
                case CHAR:
                case VARCHAR:
                    return StringData.fromString(text);
                case BOOLEAN:
                    if (n.isBoolean()) return n.booleanValue();
                    if (text.equalsIgnoreCase("true") || text.equals("1")) return true;
                    if (text.equalsIgnoreCase("false") || text.equals("0")) return false;
                    return null;
                case TINYINT:
                    return (byte) Long.parseLong(text.trim());
                case SMALLINT:
                    return (short) Long.parseLong(text.trim());
                case INTEGER:
                    return (int) new BigDecimal(text.trim()).longValueExact();
                case BIGINT:
                    return new BigDecimal(text.trim()).longValueExact();
                case FLOAT:
                    return Float.parseFloat(text.trim());
                case DOUBLE:
                    return Double.parseDouble(text.trim());
                case DECIMAL: {
                    DecimalType d = (DecimalType) t;
                    return DecimalData.fromBigDecimal(new BigDecimal(text.trim()), d.getPrecision(), d.getScale());
                }
                case DATE: {
                    Long ms = Cursors.epochMillis(text);
                    return ms == null ? null : (int) Math.floorDiv(ms, 86_400_000L);
                }
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                    Long ms = Cursors.epochMillis(text);
                    return ms == null ? null : TimestampData.fromEpochMillis(ms);
                }
                default:
                    return null;
            }
        } catch (RuntimeException e) {
            return null;
        }
    }
}
