package io.featurelake.flink.http.source;

import io.featurelake.flink.http.Cursors;
import io.featurelake.flink.http.HttpScanConfig;
import io.featurelake.flink.http.JsonPaths;
import io.featurelake.flink.http.Pager;
import io.featurelake.flink.http.RowConverter;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.table.data.RowData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Reads the split's API one page at a time. The HTTP request runs on a fetcher thread; its
 * page is emitted and the split's progress updated on the task thread, together, so a
 * checkpoint holds exactly the pages already emitted. After a restore the reader re-reads
 * from the page after the last emitted one (a page fetched but not yet emitted is fetched
 * again). Upserts into a primary-key table make a re-read harmless.
 */
public final class HttpReader implements SourceReader<RowData, HttpSplit> {
    private static final Logger LOG = LoggerFactory.getLogger(HttpReader.class);

    private final HttpScanConfig cfg;
    private final RowConverter converter;
    private final Pager pager;
    private final ExecutorService fetcher;
    private final ScheduledExecutorService timer;
    private HttpSplit split;
    private CompletableFuture<Pager.Page> pending;
    private CompletableFuture<Void> available = new CompletableFuture<>();

    public HttpReader(HttpScanConfig cfg, RowConverter converter) {
        this.cfg = cfg;
        this.converter = converter;
        this.pager = new Pager(cfg);
        this.fetcher = Executors.newSingleThreadExecutor(r -> daemon(r, "http-scan-fetcher"));
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> daemon(r, "http-scan-timer"));
    }

    private static Thread daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    @Override
    public void start() { }

    @Override
    public InputStatus pollNext(ReaderOutput<RowData> output) throws Exception {
        if (split == null) return InputStatus.NOTHING_AVAILABLE;
        if (pending != null) {
            if (!pending.isDone()) return wait(pending.thenApply(p -> null));
            Pager.Page page;
            try {
                page = pending.join();
            } catch (CompletionException e) {
                throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
            } finally {
                pending = null;
            }
            emit(page, output);
            return InputStatus.MORE_AVAILABLE;
        }
        long now = System.currentTimeMillis();
        if (!split.inRun) {
            if (now < split.nextRunAt) {
                CompletableFuture<Void> f = new CompletableFuture<>();
                timer.schedule(() -> f.complete(null), split.nextRunAt - now, TimeUnit.MILLISECONDS);
                return wait(f);
            }
            split.inRun = true;
            split.runStart = split.cursor;
            split.runMax = split.cursor;
            split.page = new Pager.PageState();
        }
        final Pager.PageState state = split.page.copy();
        final java.util.Map<String, String> since = Cursors.placeholders(cfg, split.runStart);
        pending = CompletableFuture.supplyAsync(() -> {
            try {
                return pager.fetch(state, since);
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        }, fetcher);
        return wait(pending.handle((p, e) -> null));
    }

    private InputStatus wait(CompletableFuture<?> f) {
        CompletableFuture<Void> a = new CompletableFuture<>();
        f.whenComplete((x, e) -> a.complete(null));
        available = a;
        return InputStatus.NOTHING_AVAILABLE;
    }

    /** Emit a page's rows and move the split past it, in one step on the task thread. */
    private void emit(Pager.Page page, ReaderOutput<RowData> output) {
        for (JsonNode r : page.records) {
            output.collect(converter.convert(r));
            if (cfg.incrementalField != null) {
                String v = Cursors.of(cfg.cursorType, JsonPaths.text(JsonPaths.get(r, cfg.incrementalField)));
                split.runMax = Cursors.max(cfg.cursorType, split.runMax, v);
            }
        }
        if (page.next != null) {
            split.page = page.next;
            return;
        }
        // The run (or, at the result cap, this query) is complete: the cursor moves on.
        split.cursor = Cursors.max(cfg.cursorType, split.cursor, split.runMax);
        LOG.info("http-scan {}: {} ({} pages, {} records, {} requests so far), cursor {}",
                page.capReached ? "query cap reached, restarting from the cursor" : "sync complete",
                cfg.url, split.page.pages + 1, split.page.records + page.records.size(), pager.requests, split.cursor);
        split.inRun = false;
        split.page = new Pager.PageState();
        split.nextRunAt = page.capReached ? 0 : System.currentTimeMillis() + cfg.interval.toMillis();
    }

    @Override
    public List<HttpSplit> snapshotState(long checkpointId) {
        return split == null ? Collections.emptyList() : Collections.singletonList(split.copy());
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return available;
    }

    @Override
    public void addSplits(List<HttpSplit> splits) {
        if (!splits.isEmpty()) {
            split = splits.get(0);
            available.complete(null);
        }
    }

    @Override
    public void notifyNoMoreSplits() { }

    @Override
    public void close() {
        fetcher.shutdownNow();
        timer.shutdownNow();
    }

    /** Requests sent so far (tests). */
    public int requests() {
        return pager.requests;
    }
}
