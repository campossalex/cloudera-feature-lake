package io.featurelake.flink.http;

import io.featurelake.flink.http.source.HttpScanSource;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * {@code 'connector' = 'http-scan'}: a JSON HTTP API as an unbounded table.
 *
 * <pre>
 * CREATE TABLE crm_contacts (player_id STRING, vip_tier STRING, updated_at TIMESTAMP(3)) WITH (
 *   'connector' = 'http-scan',
 *   'url' = 'https://api.hubapi.com/crm/v3/objects/contacts/search', 'method' = 'POST',
 *   'body' = '{"filterGroups":[...{since_ms}...], "limit": 100}',
 *   'records.path' = 'results',
 *   'pagination.type' = 'cursor', 'pagination.cursor.path' = 'paging.next.after',
 *   'pagination.cursor.param' = 'body:after',
 *   'incremental.field' = 'updatedAt', 'interval' = '60 s',
 *   'auth.type' = 'bearer', 'auth.token' = '...',
 *   'json.path.player_id' = 'properties.player_id', 'json.path.vip_tier' = 'properties.vip_tier');
 * </pre>
 *
 * Prefixed options: {@code param.<name>} (query parameters), {@code header.<name>},
 * {@code json.path.<column>}. {since}, {since_iso_ms}, {since_ms} and {since_s} are filled
 * into the url, params, headers and body from the incremental cursor.
 */
public final class HttpScanTableFactory implements DynamicTableSourceFactory {
    public static final String IDENTIFIER = "http-scan";

    static final ConfigOption<String> URL = ConfigOptions.key("url").stringType().noDefaultValue();
    static final ConfigOption<String> METHOD = ConfigOptions.key("method").stringType().defaultValue("GET");
    static final ConfigOption<String> BODY = ConfigOptions.key("body").stringType().noDefaultValue();
    static final ConfigOption<Duration> TIMEOUT = ConfigOptions.key("request.timeout").durationType().defaultValue(Duration.ofSeconds(30));
    static final ConfigOption<Integer> RETRY_MAX = ConfigOptions.key("retry.max").intType().defaultValue(5);
    static final ConfigOption<Double> MAX_RPS = ConfigOptions.key("max-rps").doubleType().defaultValue(0.0);
    static final ConfigOption<String> RECORDS = ConfigOptions.key("records.path").stringType().defaultValue("");
    static final ConfigOption<String> PAGINATION = ConfigOptions.key("pagination.type").stringType().defaultValue("none");
    static final ConfigOption<String> NEXT_PATH = ConfigOptions.key("pagination.next.path").stringType().noDefaultValue();
    static final ConfigOption<String> CURSOR_PATH = ConfigOptions.key("pagination.cursor.path").stringType().noDefaultValue();
    static final ConfigOption<String> CURSOR_PARAM = ConfigOptions.key("pagination.cursor.param").stringType().noDefaultValue();
    static final ConfigOption<String> HAS_MORE = ConfigOptions.key("pagination.has-more.path").stringType().noDefaultValue();
    static final ConfigOption<String> OFFSET_PARAM = ConfigOptions.key("pagination.offset.param").stringType().noDefaultValue();
    static final ConfigOption<String> PAGE_PARAM = ConfigOptions.key("pagination.page.param").stringType().noDefaultValue();
    static final ConfigOption<Long> PAGE_START = ConfigOptions.key("pagination.start").longType().defaultValue(-1L);
    static final ConfigOption<Integer> LIMIT = ConfigOptions.key("pagination.limit").intType().defaultValue(0);
    static final ConfigOption<Integer> MAX_PAGES = ConfigOptions.key("pagination.max-pages").intType().defaultValue(1000);
    static final ConfigOption<String> INC_FIELD = ConfigOptions.key("incremental.field").stringType().noDefaultValue();
    static final ConfigOption<String> INC_TYPE = ConfigOptions.key("incremental.type").stringType().defaultValue("timestamp");
    static final ConfigOption<String> INC_INITIAL = ConfigOptions.key("incremental.initial").stringType().noDefaultValue();
    static final ConfigOption<Duration> INC_OVERLAP = ConfigOptions.key("incremental.overlap").durationType().defaultValue(Duration.ZERO);
    static final ConfigOption<Long> INC_RESTART = ConfigOptions.key("incremental.restart-after-records").longType().defaultValue(0L);
    static final ConfigOption<Duration> INTERVAL = ConfigOptions.key("interval").durationType().defaultValue(Duration.ofSeconds(60));
    static final ConfigOption<String> AUTH = ConfigOptions.key("auth.type").stringType().defaultValue("none");
    static final ConfigOption<String> AUTH_TOKEN = ConfigOptions.key("auth.token").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_HEADER_NAME = ConfigOptions.key("auth.header.name").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_HEADER_VALUE = ConfigOptions.key("auth.header.value").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_USER = ConfigOptions.key("auth.username").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_PASSWORD = ConfigOptions.key("auth.password").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_TOKEN_URL = ConfigOptions.key("auth.token-url").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_CLIENT_ID = ConfigOptions.key("auth.client-id").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_CLIENT_SECRET = ConfigOptions.key("auth.client-secret").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_SCOPE = ConfigOptions.key("auth.scope").stringType().noDefaultValue();
    static final ConfigOption<String> AUTH_INSTANCE = ConfigOptions.key("auth.instance-url-field").stringType().defaultValue("instance_url");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(Arrays.asList(URL));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(Arrays.asList(METHOD, BODY, TIMEOUT, RETRY_MAX, MAX_RPS, RECORDS, PAGINATION, NEXT_PATH,
                CURSOR_PATH, CURSOR_PARAM, HAS_MORE, OFFSET_PARAM, PAGE_PARAM, PAGE_START, LIMIT, MAX_PAGES, INC_FIELD,
                INC_TYPE, INC_INITIAL, INC_OVERLAP, INC_RESTART, INTERVAL, AUTH, AUTH_TOKEN, AUTH_HEADER_NAME,
                AUTH_HEADER_VALUE, AUTH_USER, AUTH_PASSWORD, AUTH_TOKEN_URL, AUTH_CLIENT_ID, AUTH_CLIENT_SECRET,
                AUTH_SCOPE, AUTH_INSTANCE));
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validateExcept("param.", "header.", "json.path.");
        RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();
        HttpScanConfig cfg = config(helper.getOptions(), context.getCatalogTable().getOptions());
        for (String col : cfg.columnPaths.keySet()) {
            if (!rowType.getFieldNames().contains(col)) {
                throw new ValidationException("json.path." + col + ": the table has no column " + col);
            }
        }
        return new Table(cfg, rowType);
    }

    static HttpScanConfig config(ReadableConfig o, Map<String, String> raw) {
        HttpScanConfig c = new HttpScanConfig();
        c.url = o.get(URL);
        c.method = o.get(METHOD).toUpperCase(Locale.ROOT);
        c.body = o.get(BODY);
        c.timeout = o.get(TIMEOUT);
        c.retryMax = o.get(RETRY_MAX);
        c.maxRps = o.get(MAX_RPS);
        c.recordsPath = o.get(RECORDS);
        c.pagination = enumOf(HttpScanConfig.Pagination.class, o.get(PAGINATION), "pagination.type");
        c.nextPath = o.get(NEXT_PATH);
        c.cursorPath = o.get(CURSOR_PATH);
        c.cursorParam = o.get(CURSOR_PARAM);
        c.hasMorePath = o.get(HAS_MORE);
        c.offsetParam = o.get(OFFSET_PARAM);
        c.pageParam = o.get(PAGE_PARAM);
        c.pageStart = o.get(PAGE_START);
        c.limit = o.get(LIMIT);
        c.maxPages = o.get(MAX_PAGES);
        c.incrementalField = o.get(INC_FIELD);
        c.cursorType = enumOf(HttpScanConfig.CursorType.class, o.get(INC_TYPE), "incremental.type");
        c.initial = o.get(INC_INITIAL);
        c.overlap = o.get(INC_OVERLAP);
        c.restartAfterRecords = o.get(INC_RESTART);
        c.interval = o.get(INTERVAL);
        c.auth = enumOf(HttpScanConfig.Auth.class, o.get(AUTH), "auth.type");
        c.token = o.get(AUTH_TOKEN);
        c.headerName = o.get(AUTH_HEADER_NAME);
        c.headerValue = o.get(AUTH_HEADER_VALUE);
        c.username = o.get(AUTH_USER);
        c.password = o.get(AUTH_PASSWORD);
        c.tokenUrl = o.get(AUTH_TOKEN_URL);
        c.clientId = o.get(AUTH_CLIENT_ID);
        c.clientSecret = o.get(AUTH_CLIENT_SECRET);
        c.scope = o.get(AUTH_SCOPE);
        c.instanceUrlField = o.get(AUTH_INSTANCE);
        raw.forEach((k, v) -> {
            if (k.startsWith("param.")) c.params.put(k.substring(6), v);
            else if (k.startsWith("header.")) c.headers.put(k.substring(7), v);
            else if (k.startsWith("json.path.")) c.columnPaths.put(k.substring(10), v);
        });
        validate(c);
        return c;
    }

    static void validate(HttpScanConfig c) {
        switch (c.pagination) {
            case NEXT_URL: need(c.nextPath, "pagination.next.path", "next_url"); break;
            case CURSOR:
                need(c.cursorPath, "pagination.cursor.path", "cursor");
                need(c.cursorParam, "pagination.cursor.param", "cursor");
                break;
            case OFFSET:
                need(c.offsetParam, "pagination.offset.param", "offset");
                if (c.limit <= 0) throw new ValidationException("pagination.type 'offset' needs 'pagination.limit' (the page size)");
                break;
            case PAGE: need(c.pageParam, "pagination.page.param", "page"); break;
            default:
        }
        switch (c.auth) {
            case BEARER: need(c.token, "auth.token", "bearer"); break;
            case HEADER:
                need(c.headerName, "auth.header.name", "header");
                need(c.headerValue, "auth.header.value", "header");
                break;
            case BASIC:
                need(c.username, "auth.username", "basic");
                need(c.password, "auth.password", "basic");
                break;
            case OAUTH2_CLIENT_CREDENTIALS:
                need(c.tokenUrl, "auth.token-url", "oauth2-client-credentials");
                need(c.clientId, "auth.client-id", "oauth2-client-credentials");
                need(c.clientSecret, "auth.client-secret", "oauth2-client-credentials");
                break;
            default:
        }
        if (!Arrays.asList("GET", "POST", "PUT").contains(c.method)) {
            throw new ValidationException("method must be GET, POST or PUT, not " + c.method);
        }
        if (c.interval.isNegative() || c.interval.isZero()) throw new ValidationException("interval must be positive");
    }

    private static void need(String v, String key, String what) {
        if (v == null || v.isBlank()) throw new ValidationException("'" + what + "' needs '" + key + "'");
    }

    private static <E extends Enum<E>> E enumOf(Class<E> type, String v, String key) {
        try {
            return Enum.valueOf(type, v.trim().replace('-', '_').toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new ValidationException("unknown " + key + " '" + v + "': one of "
                    + Arrays.toString(type.getEnumConstants()).toLowerCase(Locale.ROOT).replace('_', '-'));
        }
    }

    /** The table: insert-only rows from an unbounded FLIP-27 source. */
    static final class Table implements ScanTableSource {
        private final HttpScanConfig cfg;
        private final RowType rowType;

        Table(HttpScanConfig cfg, RowType rowType) {
            this.cfg = cfg;
            this.rowType = rowType;
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext ctx) {
            return SourceProvider.of(new HttpScanSource(cfg, rowType));
        }

        @Override
        public DynamicTableSource copy() {
            return new Table(cfg, rowType);
        }

        @Override
        public String asSummaryString() {
            return "http-scan(" + cfg.url + ")";
        }
    }
}
