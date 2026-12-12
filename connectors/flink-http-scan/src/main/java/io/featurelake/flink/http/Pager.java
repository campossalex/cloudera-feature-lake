package io.featurelake.flink.http;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Fetches one page of an API: builds the request from the config, the run's {since}
 * placeholders and the page position; sends it with auth, rate limiting and retries; reads
 * the records and works out where the next page is. Holds no checkpointed state itself.
 */
public class Pager {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern LINK_NEXT = Pattern.compile("<([^>]+)>\\s*;[^,]*rel=\"?next\"?");

    /** Where a run is: what the next request reads. Checkpointed in the split. */
    public static final class PageState implements Serializable {
        private static final long serialVersionUID = 1L;
        public String nextUrl;      // next_url / link_header: the URL to read next
        public String token;        // cursor: the token to send
        public long position = -1;  // offset / page: the value to send (-1: the first page)
        public int pages;           // pages read in this run
        public long records;        // records read in this query (for the result cap)

        public PageState copy() {
            PageState p = new PageState();
            p.nextUrl = nextUrl; p.token = token; p.position = position; p.pages = pages; p.records = records;
            return p;
        }
    }

    /** One page: its records, and the next page's state (null when the run is complete). */
    public static final class Page {
        public final List<JsonNode> records;
        public final PageState next;
        public final boolean capReached;   // the query hit restart-after-records: restart from the cursor

        Page(List<JsonNode> records, PageState next, boolean capReached) {
            this.records = records; this.next = next; this.capReached = capReached;
        }
    }

    private final HttpScanConfig cfg;
    private transient HttpClient client;
    private String accessToken;
    private long tokenExpiresAt;
    private String instanceUrl;
    private long lastRequestAt;
    /** Requests sent, for tests and logs. */
    public int requests;

    public Pager(HttpScanConfig cfg) {
        this.cfg = cfg;
    }

    private HttpClient client() {
        if (client == null) {
            client = HttpClient.newBuilder().connectTimeout(cfg.timeout)
                    .followRedirects(HttpClient.Redirect.NORMAL).build();
        }
        return client;
    }

    public Page fetch(PageState state, Map<String, String> since) throws IOException, InterruptedException {
        HttpScanConfig.Pagination p = cfg.pagination;
        String url;
        String body = Cursors.fill(cfg.body, since);
        if (state.nextUrl != null) {
            url = state.nextUrl;
        } else {
            Map<String, String> params = new LinkedHashMap<>();
            cfg.params.forEach((k, v) -> params.put(k, Cursors.fill(v, since)));
            ObjectNode bodyJson = body == null || body.isBlank() ? null : (ObjectNode) JSON.readTree(body);
            long position = state.position >= 0 ? state.position : cfg.firstPage();
            if (p == HttpScanConfig.Pagination.CURSOR && state.token != null) {
                bodyJson = inject(cfg.cursorParam, state.token, params, bodyJson);
            } else if (p == HttpScanConfig.Pagination.OFFSET) {
                bodyJson = inject(cfg.offsetParam, position, params, bodyJson);
            } else if (p == HttpScanConfig.Pagination.PAGE) {
                bodyJson = inject(cfg.pageParam, position, params, bodyJson);
            }
            if (bodyJson != null) body = JSON.writeValueAsString(bodyJson);
            url = withQuery(resolve(Cursors.fill(cfg.url, since)), params);
        }

        HttpResponse<String> resp = send(url, body);
        JsonNode root = resp.body() == null || resp.body().isBlank() ? JsonPaths.emptyArray() : JSON.readTree(resp.body());
        List<JsonNode> records = JsonPaths.records(root, cfg.recordsPath);

        PageState next = state.copy();
        next.pages++;
        next.records += records.size();
        boolean more;
        switch (p) {
            case NEXT_URL: {
                String n = JsonPaths.text(JsonPaths.get(root, cfg.nextPath));
                more = n != null && !n.isBlank();
                next.nextUrl = more ? resolveAgainst(url, n) : null;
                break;
            }
            case LINK_HEADER: {
                String n = linkNext(resp);
                more = n != null;
                next.nextUrl = more ? resolveAgainst(url, n) : null;
                break;
            }
            case CURSOR: {
                String t;
                if (cfg.cursorPath.startsWith("$last.")) {
                    t = records.isEmpty() ? null : JsonPaths.text(JsonPaths.get(records.get(records.size() - 1), cfg.cursorPath.substring(6)));
                } else {
                    t = JsonPaths.text(JsonPaths.get(root, cfg.cursorPath));
                }
                more = t != null && !t.isBlank() && !records.isEmpty();
                next.token = t;
                break;
            }
            case OFFSET: {
                long position = state.position >= 0 ? state.position : cfg.firstPage();
                more = !records.isEmpty() && (cfg.limit <= 0 || records.size() >= cfg.limit);
                next.position = position + records.size();
                break;
            }
            case PAGE: {
                long position = state.position >= 0 ? state.position : cfg.firstPage();
                more = !records.isEmpty() && (cfg.limit <= 0 || records.size() >= cfg.limit);
                next.position = position + 1;
                break;
            }
            default:
                more = false;
        }
        if (more && cfg.hasMorePath != null) {
            JsonNode h = JsonPaths.get(root, cfg.hasMorePath);
            if (h != null && !h.asBoolean(true)) more = false;
        }
        if (more && next.pages >= cfg.maxPages) more = false;   // a cursor that never ends
        boolean cap = more && cfg.restartAfterRecords > 0 && next.records >= cfg.restartAfterRecords;
        return new Page(records, more && !cap ? next : null, cap);
    }

    // ── request building ────────────────────────────────────────────────────────

    /** Put a pagination value into the query ("query:after") or the JSON body ("body:paging.after"). */
    private static ObjectNode inject(String where, Object value, Map<String, String> params, ObjectNode body) {
        if (where == null) return body;
        if (where.startsWith("body:")) {
            ObjectNode b = body != null ? body : JSON.createObjectNode();
            JsonPaths.set(b, where.substring(5), value);
            return b;
        }
        params.put(where.startsWith("query:") ? where.substring(6) : where, String.valueOf(value));
        return body;
    }

    private String resolve(String url) throws IOException, InterruptedException {
        if (url.startsWith("/")) {
            if (cfg.auth == HttpScanConfig.Auth.OAUTH2_CLIENT_CREDENTIALS) {
                ensureToken(false);
                if (instanceUrl != null) return instanceUrl.replaceAll("/+$", "") + url;
            }
            throw new IOException("url " + url + " is a path, but auth gave no instance URL");
        }
        return url;
    }

    private static String resolveAgainst(String base, String next) {
        return URI.create(base).resolve(next).toString();
    }

    private static String withQuery(String url, Map<String, String> params) {
        if (params.isEmpty()) return url;
        StringBuilder sb = new StringBuilder(url);
        char sep = url.contains("?") ? '&' : '?';
        for (Map.Entry<String, String> e : params.entrySet()) {
            sb.append(sep).append(enc(e.getKey())).append('=').append(enc(e.getValue()));
            sep = '&';
        }
        return sb.toString();
    }

    private static String enc(String s) {
        return URLEncoder.encode(s == null ? "" : s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String linkNext(HttpResponse<?> resp) {
        for (String h : resp.headers().allValues("Link")) {
            Matcher m = LINK_NEXT.matcher(h);
            if (m.find()) return m.group(1);
        }
        return null;
    }

    // ── sending: auth, rate limit, retries ──────────────────────────────────────

    private HttpResponse<String> send(String url, String body) throws IOException, InterruptedException {
        boolean refreshed = false;
        IOException last = null;
        for (int attempt = 0; attempt <= cfg.retryMax; attempt++) {
            pace();
            HttpRequest.Builder rb = HttpRequest.newBuilder(URI.create(url)).timeout(cfg.timeout)
                    .header("Accept", "application/json");
            cfg.headers.forEach(rb::header);
            authorize(rb);
            String method = cfg.method.toUpperCase();
            if (body != null && !body.isBlank() && !method.equals("GET")) {
                rb.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body));
            } else {
                rb.method(method, HttpRequest.BodyPublishers.noBody());
            }
            HttpResponse<String> resp;
            try {
                requests++;
                resp = client().send(rb.build(), HttpResponse.BodyHandlers.ofString());
            } catch (IOException e) {
                last = e;
                Thread.sleep(backoff(attempt, null));
                continue;
            }
            int s = resp.statusCode();
            if (s >= 200 && s < 300) return resp;
            if (s == 401 && cfg.auth == HttpScanConfig.Auth.OAUTH2_CLIENT_CREDENTIALS && !refreshed) {
                ensureToken(true);
                refreshed = true;
                attempt--;
                continue;
            }
            last = new IOException("HTTP " + s + " from " + redact(url) + ": " + abbreviate(resp.body()));
            if (s == 429 || s >= 500) {
                Thread.sleep(backoff(attempt, resp.headers().firstValue("Retry-After")));
                continue;
            }
            throw last;   // 4xx: a wrong request or credentials, not worth retrying
        }
        throw last;
    }

    private void pace() throws InterruptedException {
        if (cfg.maxRps > 0) {
            long gap = (long) (1000 / cfg.maxRps), wait = lastRequestAt + gap - System.currentTimeMillis();
            if (wait > 0) Thread.sleep(wait);
        }
        lastRequestAt = System.currentTimeMillis();
    }

    static long backoff(int attempt, Optional<String> retryAfter) {
        if (retryAfter != null && retryAfter.isPresent()) {
            try {
                return Math.min(300_000L, Long.parseLong(retryAfter.get().trim()) * 1000L);
            } catch (NumberFormatException ignored) { }
        }
        return Math.min(60_000L, 1000L << Math.min(attempt, 6));
    }

    private void authorize(HttpRequest.Builder rb) throws IOException, InterruptedException {
        switch (cfg.auth) {
            case BEARER:
                rb.header("Authorization", "Bearer " + cfg.token);
                break;
            case HEADER:
                rb.header(cfg.headerName, cfg.headerValue);
                break;
            case BASIC:
                rb.header("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                        (cfg.username + ":" + cfg.password).getBytes(StandardCharsets.UTF_8)));
                break;
            case OAUTH2_CLIENT_CREDENTIALS:
                ensureToken(false);
                rb.header("Authorization", "Bearer " + accessToken);
                break;
            default:
        }
    }

    /** OAuth2 client credentials: a token, cached until a minute before it expires. */
    private void ensureToken(boolean force) throws IOException, InterruptedException {
        if (!force && accessToken != null && System.currentTimeMillis() < tokenExpiresAt) return;
        List<String> form = new ArrayList<>();
        form.add("grant_type=client_credentials");
        form.add("client_id=" + enc(cfg.clientId));
        form.add("client_secret=" + enc(cfg.clientSecret));
        if (cfg.scope != null && !cfg.scope.isBlank()) form.add("scope=" + enc(cfg.scope));
        HttpRequest req = HttpRequest.newBuilder(URI.create(cfg.tokenUrl)).timeout(cfg.timeout)
                .header("Content-Type", "application/x-www-form-urlencoded").header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(String.join("&", form))).build();
        requests++;
        HttpResponse<String> resp = client().send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() / 100 != 2) {
            throw new IOException("OAuth2 token request to " + cfg.tokenUrl + " failed: HTTP " + resp.statusCode() + ": " + abbreviate(resp.body()));
        }
        JsonNode t = JSON.readTree(resp.body());
        accessToken = JsonPaths.text(t.get("access_token"));
        if (accessToken == null) throw new IOException("OAuth2 token response has no access_token");
        long expires = t.has("expires_in") ? t.get("expires_in").asLong(3600) : 3600;
        tokenExpiresAt = System.currentTimeMillis() + Math.max(60, expires - 60) * 1000L;
        if (cfg.instanceUrlField != null && !cfg.instanceUrlField.isBlank()) {
            String iu = JsonPaths.text(t.get(cfg.instanceUrlField));
            if (iu != null) instanceUrl = iu;
        }
    }

    private static String redact(String url) {
        int q = url.indexOf('?');
        return q < 0 ? url : url.substring(0, q) + "?…";
    }

    private static String abbreviate(String s) {
        if (s == null) return "";
        return s.length() > 400 ? s.substring(0, 400) + "…" : s;
    }
}
