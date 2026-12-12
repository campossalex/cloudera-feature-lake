package io.featurelake.flink.http.source;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import java.util.ArrayList;
import java.util.List;

/** Hands the source's one split to subtask 0. Its checkpoint: the split, while unassigned. */
public final class HttpEnumerator implements SplitEnumerator<HttpSplit, List<HttpSplit>> {
    private final SplitEnumeratorContext<HttpSplit> context;
    private final List<HttpSplit> unassigned;

    public HttpEnumerator(SplitEnumeratorContext<HttpSplit> context, List<HttpSplit> unassigned) {
        this.context = context;
        this.unassigned = new ArrayList<>(unassigned);
    }

    @Override
    public void start() { }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) { }

    @Override
    public void addSplitsBack(List<HttpSplit> splits, int subtaskId) {
        unassigned.addAll(splits);
        assign();
    }

    @Override
    public void addReader(int subtaskId) {
        assign();
    }

    private void assign() {
        if (!unassigned.isEmpty() && context.registeredReaders().containsKey(0)) {
            for (HttpSplit s : unassigned) context.assignSplit(s, 0);
            unassigned.clear();
        }
    }

    @Override
    public List<HttpSplit> snapshotState(long checkpointId) {
        List<HttpSplit> out = new ArrayList<>();
        for (HttpSplit s : unassigned) out.add(s.copy());
        return out;
    }

    @Override
    public void close() { }
}
