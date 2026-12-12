package io.featurelake.flink.http.source;

import io.featurelake.flink.http.Pager;
import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The one split of an http-scan source, and its whole progress: the incremental cursor, and
 * for a run in progress the cursor it started from, the largest value seen so far, and the
 * next page to read. Checkpointed by the reader, so a restored job resumes at that page.
 */
public final class HttpSplit implements SourceSplit {
    public static final String ID = "http-0";

    public String cursor;               // high-water mark of the last complete run
    public boolean inRun;
    public String runStart;             // the cursor the run's {since} came from
    public String runMax;               // the largest incremental value read in this run
    public Pager.PageState page = new Pager.PageState();
    public long nextRunAt;              // epoch ms when the next run may start

    @Override
    public String splitId() {
        return ID;
    }

    public HttpSplit copy() {
        HttpSplit s = new HttpSplit();
        s.cursor = cursor; s.inRun = inRun; s.runStart = runStart; s.runMax = runMax;
        s.page = page.copy(); s.nextRunAt = nextRunAt;
        return s;
    }

    @Override
    public String toString() {
        return "HttpSplit{cursor=" + cursor + ", inRun=" + inRun + ", runStart=" + runStart + ", runMax=" + runMax
                + ", pages=" + page.pages + ", records=" + page.records + "}";
    }
}
