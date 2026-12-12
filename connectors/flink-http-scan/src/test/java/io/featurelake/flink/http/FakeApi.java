package io.featurelake.flink.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A local API with one endpoint per pagination style, over the same records:
 * {"id": "r7", "n": 7, "updatedAt": "...", "properties": {"tier": "T1"}}.
 * Every endpoint returns only records updated after since_ms (query or body), in id order.
 */
public final class FakeApi implements AutoCloseable {
    static final ObjectMapper JSON = new ObjectMapper();
    static final long BASE = Instant.parse("2024-01-01T00:00:00Z").toEpochMilli();

    final HttpServer server;
    final List<ObjectNode> records = new CopyOnWriteArrayList<>();
    final AtomicInteger hits = new AtomicInteger();
    final List<String> seen = new CopyOnWriteArrayList<>();       // "METHOD path?query body"
    volatile int pageSize = 10;
    volatile long delayMs;
    final AtomicInteger throttleNext = new AtomicInteger();       // answer 429 this many times
    final AtomicInteger tokenIssued = new AtomicInteger();
    volatile String validToken;

    FakeApi(int n) throws IOException {
        for (int i = 1; i <= n; i++) add(i, BASE + i * 1000L);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
        server.start();
    }

    void add(int i, long updatedMs) {
        ObjectNode r = JSON.createObjectNode();
        r.put("id", "r" + i);
        r.put("n", i);
        r.put("updatedAt", Instant.ofEpochMilli(updatedMs).toString());
        r.putObject("properties").put("tier", "T" + (i % 3));
        records.removeIf(x -> x.get("id").asText().equals("r" + i));
        records.add(r);
        records.sort((a, b) -> Integer.compare(a.get("n").asInt(), b.get("n").asInt()));
    }

    String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private List<ObjectNode> after(long sinceMs) {
        List<ObjectNode> out = new ArrayList<>();
        for (ObjectNode r : records) {
            if (Instant.parse(r.get("updatedAt").asText()).toEpochMilli() > sinceMs) out.add(r);
        }
        return out;
    }

    private void handle(HttpExchange ex) throws IOException {
        hits.incrementAndGet();
        String path = ex.getRequestURI().getPath();
        Map<String, String> q = query(ex.getRequestURI().getRawQuery());
        String bodyText = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        JsonNode body = bodyText.trim().startsWith("{") ? JSON.readTree(bodyText) : JSON.createObjectNode();   // the token request is a form
        seen.add(ex.getRequestMethod() + " " + ex.getRequestURI() + " " + bodyText);
        if (delayMs > 0) {
            try { Thread.sleep(delayMs); } catch (InterruptedException ignored) { }
        }
        if (path.equals("/oauth/token")) {
            validToken = "tok" + tokenIssued.incrementAndGet();
            send(ex, 200, "{\"access_token\":\"" + validToken + "\",\"expires_in\":3600,\"instance_url\":\""
                    + url("") + "\"}", null);
            return;
        }
        if (throttleNext.get() > 0) {
            throttleNext.decrementAndGet();
            send(ex, 429, "{\"error\":\"slow down\"}", Map.of("Retry-After", "0"));
            return;
        }
        if (path.startsWith("/secure")) {
            String auth = ex.getRequestHeaders().getFirst("Authorization");
            if (validToken == null || !("Bearer " + validToken).equals(auth)) {
                send(ex, 401, "{\"error\":\"bad token\"}", null);
                return;
            }
            path = path.substring("/secure".length());
        }
        long since = Long.parseLong(q.getOrDefault("since_ms", body.path("since_ms").asText("0")));
        List<ObjectNode> rs = after(since);
        int size = pageSize;
        ObjectNode out = JSON.createObjectNode();
        switch (path) {
            case "/next": {          // Salesforce: records + a relative nextRecordsUrl
                int off = Integer.parseInt(q.getOrDefault("o", "0"));
                out.set("records", slice(rs, off, size));
                if (off + size < rs.size()) out.put("nextRecordsUrl", "/next?o=" + (off + size) + "&since_ms=" + since);
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/cursor": {        // HubSpot search: body after, paging.next.after
                int off = body.path("after").asInt(0);
                out.set("results", slice(rs, off, size));
                if (off + size < rs.size()) out.putObject("paging").putObject("next").put("after", String.valueOf(off + size));
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/stripe": {        // starting_after = the last id, has_more
                String sa = q.get("starting_after");
                int off = 0;
                if (sa != null) for (int i = 0; i < rs.size(); i++) if (rs.get(i).get("id").asText().equals(sa)) off = i + 1;
                out.set("data", slice(rs, off, size));
                out.put("has_more", off + size < rs.size());
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/offset": {        // a bare array, offset & limit
                int off = Integer.parseInt(q.getOrDefault("offset", "0"));
                int lim = Integer.parseInt(q.getOrDefault("limit", String.valueOf(size)));
                send(ex, 200, slice(rs, off, lim).toString(), null);
                return;
            }
            case "/page": {          // page numbers from 1
                int page = Integer.parseInt(q.getOrDefault("page", "1"));
                out.set("items", slice(rs, (page - 1) * size, size));
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/link": {          // GitHub: an array and a Link header
                int off = Integer.parseInt(q.getOrDefault("o", "0"));
                Map<String, String> h = off + size < rs.size()
                        ? Map.of("Link", "<" + url("/link?o=" + (off + size) + "&since_ms=" + since) + ">; rel=\"next\", <x>; rel=\"last\"")
                        : null;
                send(ex, 200, slice(rs, off, size).toString(), h);
                return;
            }
            case "/graphql": {       // GraphQL: variables.after, edges[*].node, pageInfo
                JsonNode vars = body.path("variables");
                int off = vars.path("after").isMissingNode() || vars.path("after").isNull() ? 0 : Integer.parseInt(vars.path("after").asText());
                long gsince = vars.path("since_ms").asLong(0);
                List<ObjectNode> grs = after(gsince);
                ArrayNode edges = JSON.createArrayNode();
                for (JsonNode r : slice(grs, off, size)) edges.addObject().set("node", r);
                ObjectNode orders = out.putObject("data").putObject("orders");
                orders.set("edges", edges);
                ObjectNode pi = orders.putObject("pageInfo");
                pi.put("hasNextPage", off + size < grs.size());
                pi.put("endCursor", String.valueOf(off + size));
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/loop": {          // a cursor that never ends
                out.set("results", slice(rs, 0, size));
                out.putObject("paging").putObject("next").put("after", "again");
                send(ex, 200, out.toString(), null);
                return;
            }
            case "/capped": {        // HubSpot's search cap: at most 25 results per query (after <= 20)
                int off = body.path("after").asInt(0);
                if (off >= 25) { send(ex, 400, "{\"error\":\"after exceeds 10k\"}", null); return; }
                out.set("results", slice(rs, off, size));
                if (off + size < rs.size()) out.putObject("paging").putObject("next").put("after", String.valueOf(off + size));
                send(ex, 200, out.toString(), null);
                return;
            }
            default:
                send(ex, 404, "{}", null);
        }
    }

    private static ArrayNode slice(List<ObjectNode> rs, int off, int n) {
        ArrayNode a = JSON.createArrayNode();
        for (int i = off; i < Math.min(rs.size(), off + n); i++) a.add(rs.get(i));
        return a;
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> m = new HashMap<>();
        if (raw == null) return m;
        for (String kv : raw.split("&")) {
            int e = kv.indexOf('=');
            if (e > 0) m.put(URLDecoder.decode(kv.substring(0, e), StandardCharsets.UTF_8), URLDecoder.decode(kv.substring(e + 1), StandardCharsets.UTF_8));
        }
        return m;
    }

    private static void send(HttpExchange ex, int status, String body, Map<String, String> headers) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        if (headers != null) headers.forEach((k, v) -> ex.getResponseHeaders().add(k, v));
        ex.sendResponseHeaders(status, b.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(b);
        }
    }
}
