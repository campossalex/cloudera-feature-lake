package io.featurelake.flink.http;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PagerTest {
    FakeApi api;

    @BeforeEach
    void up() throws IOException {
        api = new FakeApi(35);
    }

    @AfterEach
    void down() {
        api.close();
    }

    HttpScanConfig cfg(String path) {
        HttpScanConfig c = new HttpScanConfig();
        c.url = api.url(path);
        c.retryMax = 3;
        return c;
    }

    /** One run, as the reader does it: pages until next is null. */
    static Run run(HttpScanConfig c, Pager p, String cursor) throws Exception {
        Run r = new Run();
        Pager.PageState s = new Pager.PageState();
        r.max = cursor;
        while (true) {
            Pager.Page page = p.fetch(s, Cursors.placeholders(c, cursor));
            for (JsonNode n : page.records) {
                r.ids.add(n.get("id").asText());
                if (c.incrementalField != null) {
                    r.max = Cursors.max(c.cursorType, r.max, Cursors.of(c.cursorType, JsonPaths.text(JsonPaths.get(n, c.incrementalField))));
                }
            }
            r.pages++;
            if (page.next == null) {
                r.cap = page.capReached;
                return r;
            }
            s = page.next;
        }
    }

    static final class Run {
        final List<String> ids = new ArrayList<>();
        int pages;
        String max;
        boolean cap;
    }

    static void allOnce(List<String> ids, int n) {
        assertEquals(n, ids.size(), "records read: " + ids);
        assertEquals(n, new LinkedHashSet<>(ids).size(), "duplicates: " + ids);
    }

    @Test
    void nextUrlFollowsRelativeLinks() throws Exception {
        HttpScanConfig c = cfg("/next");
        c.recordsPath = "records";
        c.pagination = HttpScanConfig.Pagination.NEXT_URL;
        c.nextPath = "nextRecordsUrl";
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertEquals(4, r.pages);
    }

    @Test
    void cursorInTheBody() throws Exception {
        HttpScanConfig c = cfg("/cursor");
        c.method = "POST";
        c.body = "{\"limit\": 10}";
        c.recordsPath = "results";
        c.pagination = HttpScanConfig.Pagination.CURSOR;
        c.cursorPath = "paging.next.after";
        c.cursorParam = "body:after";
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertTrue(api.seen.get(1).contains("\"after\":\"10\""), api.seen.get(1));
    }

    @Test
    void cursorFromTheLastRecordWithHasMore() throws Exception {
        HttpScanConfig c = cfg("/stripe");
        c.recordsPath = "data";
        c.pagination = HttpScanConfig.Pagination.CURSOR;
        c.cursorPath = "$last.id";
        c.cursorParam = "query:starting_after";
        c.hasMorePath = "has_more";
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertEquals(4, r.pages);
        assertTrue(api.seen.get(1).contains("starting_after=r10"), api.seen.get(1));
    }

    @Test
    void offsetUntilAShortPage() throws Exception {
        HttpScanConfig c = cfg("/offset");
        c.params.put("limit", "10");
        c.pagination = HttpScanConfig.Pagination.OFFSET;
        c.offsetParam = "query:offset";
        c.limit = 10;
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertEquals(4, r.pages);
    }

    @Test
    void pageNumbersFromOne() throws Exception {
        HttpScanConfig c = cfg("/page");
        c.recordsPath = "items";
        c.pagination = HttpScanConfig.Pagination.PAGE;
        c.pageParam = "query:page";
        c.limit = 10;
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertTrue(api.seen.get(0).contains("page=1"), api.seen.get(0));
    }

    @Test
    void linkHeader() throws Exception {
        HttpScanConfig c = cfg("/link");
        c.pagination = HttpScanConfig.Pagination.LINK_HEADER;
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertEquals(4, r.pages);
    }

    @Test
    void graphqlWithBodyVariablesAndWildcardRecords() throws Exception {
        HttpScanConfig c = cfg("/graphql");
        c.method = "POST";
        c.body = "{\"query\": \"query($after: String) { orders(after: $after) { edges { node { id } } } }\", \"variables\": {\"since_ms\": \"{since_ms}\"}}";
        c.recordsPath = "data.orders.edges[*].node";
        c.pagination = HttpScanConfig.Pagination.CURSOR;
        c.cursorPath = "data.orders.pageInfo.endCursor";
        c.cursorParam = "body:variables.after";
        c.hasMorePath = "data.orders.pageInfo.hasNextPage";
        c.incrementalField = "updatedAt";
        Run r = run(c, new Pager(c), null);
        allOnce(r.ids, 35);
        assertEquals(Long.toString(FakeApi.BASE + 35_000), r.max);
        // the next run asks only for what changed since
        api.add(36, FakeApi.BASE + 99_000);
        Run r2 = run(c, new Pager(c), r.max);
        assertEquals(List.of("r36"), r2.ids);
    }

    @Test
    void maxPagesStopsACursorThatNeverEnds() throws Exception {
        HttpScanConfig c = cfg("/loop");
        c.method = "POST";
        c.recordsPath = "results";
        c.pagination = HttpScanConfig.Pagination.CURSOR;
        c.cursorPath = "paging.next.after";
        c.cursorParam = "body:after";
        c.maxPages = 5;
        Run r = run(c, new Pager(c), null);
        assertEquals(5, r.pages);
    }

    @Test
    void retriesOn429() throws Exception {
        HttpScanConfig c = cfg("/link");
        c.pagination = HttpScanConfig.Pagination.LINK_HEADER;
        api.throttleNext.set(2);
        Pager p = new Pager(c);
        Run r = run(c, p, null);
        allOnce(r.ids, 35);
        assertEquals(6, p.requests);
    }

    @Test
    void failsOnAClientError() {
        HttpScanConfig c = cfg("/nope");
        IOException e = assertThrows(IOException.class, () -> run(c, new Pager(c), null));
        assertTrue(e.getMessage().contains("HTTP 404"), e.getMessage());
    }

    @Test
    void incrementalWithOverlap() throws Exception {
        HttpScanConfig c = cfg("/offset");
        c.params.put("since_ms", "{since_ms}");
        c.params.put("limit", "10");
        c.pagination = HttpScanConfig.Pagination.OFFSET;
        c.offsetParam = "query:offset";
        c.limit = 10;
        c.incrementalField = "updatedAt";
        Run r1 = run(c, new Pager(c), null);
        allOnce(r1.ids, 35);
        // r3 changes, r36 is new
        api.add(3, FakeApi.BASE + 50_000);
        api.add(36, FakeApi.BASE + 51_000);
        Run r2 = run(c, new Pager(c), r1.max);
        assertEquals(List.of("r3", "r36"), r2.ids);
        // with a 2 s overlap the next run also re-reads what changed in the last 2 s
        c.overlap = Duration.ofSeconds(2);
        Run r3 = run(c, new Pager(c), r2.max);
        assertEquals(List.of("r3", "r36"), r3.ids);
    }

    @Test
    void resultCapRestartsTheQueryFromTheCursor() throws Exception {
        HttpScanConfig c = cfg("/capped");
        c.method = "POST";
        c.body = "{\"since_ms\": \"{since_ms}\"}";
        c.recordsPath = "results";
        c.pagination = HttpScanConfig.Pagination.CURSOR;
        c.cursorPath = "paging.next.after";
        c.cursorParam = "body:after";
        c.incrementalField = "updatedAt";
        c.restartAfterRecords = 20;
        Set<String> all = new LinkedHashSet<>();
        String cursor = null;
        int queries = 0;
        Run r;
        do {
            r = run(c, new Pager(c), cursor);
            all.addAll(r.ids);
            cursor = r.max;
            queries++;
        } while (r.cap && queries < 10);
        assertEquals(35, all.size());
        assertEquals(2, queries);
    }

    @Test
    void oauthClientCredentialsWithInstanceUrlAndRefresh() throws Exception {
        HttpScanConfig c = new HttpScanConfig();
        c.url = "/secure/next";
        c.recordsPath = "records";
        c.pagination = HttpScanConfig.Pagination.NEXT_URL;
        c.nextPath = "nextRecordsUrl";
        c.auth = HttpScanConfig.Auth.OAUTH2_CLIENT_CREDENTIALS;
        c.tokenUrl = api.url("/oauth/token");
        c.clientId = "id";
        c.clientSecret = "secret";
        Pager p = new Pager(c);
        // nextRecordsUrl is relative to the instance URL, outside /secure: only the first page is secured here
        Run r = run(c, p, null);
        assertEquals(35, r.ids.size());
        assertEquals(1, api.tokenIssued.get());
        api.validToken = "revoked";                 // the token expires on the server
        Pager.Page page = p.fetch(new Pager.PageState(), Cursors.placeholders(c, null));
        assertEquals(10, page.records.size());
        assertEquals(2, api.tokenIssued.get());     // refreshed once on the 401
    }
}
