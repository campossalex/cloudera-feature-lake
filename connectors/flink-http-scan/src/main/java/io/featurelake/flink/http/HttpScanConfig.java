package io.featurelake.flink.http;

import java.io.Serializable;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/** Everything one http-scan source needs, built from the table's WITH options. */
public final class HttpScanConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Pagination { NONE, NEXT_URL, CURSOR, OFFSET, PAGE, LINK_HEADER }

    public enum CursorType { TIMESTAMP, NUMBER, STRING }

    public enum Auth { NONE, BEARER, HEADER, BASIC, OAUTH2_CLIENT_CREDENTIALS }

    // request
    public String url;                                  // absolute, or a path when auth gives an instance URL
    public String method = "GET";
    public Map<String, String> params = new LinkedHashMap<>();
    public Map<String, String> headers = new LinkedHashMap<>();
    public String body;                                 // JSON text, may hold {since} placeholders
    public Duration timeout = Duration.ofSeconds(30);
    public int retryMax = 5;
    public double maxRps;                               // 0: no limit

    // response
    public String recordsPath = "";                     // "" = the response itself (an array, or one record)
    public Map<String, String> columnPaths = new LinkedHashMap<>();

    // pagination
    public Pagination pagination = Pagination.NONE;
    public String nextPath;                             // next_url: where the next URL is
    public String cursorPath;                           // cursor: where the token is ("$last.id": the last record's id)
    public String cursorParam;                          // "query:after" or "body:variables.after"
    public String hasMorePath;                          // optional: stop when it is false
    public String offsetParam;                          // offset / page: "query:offset" or "body:..."
    public String pageParam;
    public long pageStart = -1;                         // -1: 0 for offset, 1 for page
    public int limit;                                   // page size, for short-page detection
    public int maxPages = 1000;

    // incremental
    public String incrementalField;                     // path in a record; null: full sync on every run
    public CursorType cursorType = CursorType.TIMESTAMP;
    public String initial;
    public Duration overlap = Duration.ZERO;
    public long restartAfterRecords;                    // > 0: start a new query from the cursor after this many records
    public Duration interval = Duration.ofSeconds(60);

    // auth
    public Auth auth = Auth.NONE;
    public String token;
    public String headerName;
    public String headerValue;
    public String username;
    public String password;
    public String tokenUrl;
    public String clientId;
    public String clientSecret;
    public String scope;
    public String instanceUrlField = "instance_url";

    public long firstPage() {
        return pageStart >= 0 ? pageStart : (pagination == Pagination.PAGE ? 1 : 0);
    }

    /** The path of a column in a record: its json.path option, else its name. */
    public String pathOf(String column) {
        return columnPaths.getOrDefault(column, column);
    }
}
