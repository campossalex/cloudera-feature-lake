package io.featurelake.flink.http.source;

import io.featurelake.flink.http.HttpScanConfig;
import io.featurelake.flink.http.RowConverter;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import java.util.Collections;
import java.util.List;

/** An unbounded source that polls one HTTP API: a single split, read by subtask 0. */
public final class HttpScanSource implements Source<RowData, HttpSplit, List<HttpSplit>> {
    private static final long serialVersionUID = 1L;

    private final HttpScanConfig cfg;
    private final RowType rowType;

    public HttpScanSource(HttpScanConfig cfg, RowType rowType) {
        this.cfg = cfg;
        this.rowType = rowType;
        new RowConverter(rowType, cfg);   // fail at planning time on an unsupported column type
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SourceReader<RowData, HttpSplit> createReader(SourceReaderContext context) {
        return new HttpReader(cfg, new RowConverter(rowType, cfg));
    }

    @Override
    public SplitEnumerator<HttpSplit, List<HttpSplit>> createEnumerator(SplitEnumeratorContext<HttpSplit> context) {
        return new HttpEnumerator(context, Collections.singletonList(new HttpSplit()));
    }

    @Override
    public SplitEnumerator<HttpSplit, List<HttpSplit>> restoreEnumerator(SplitEnumeratorContext<HttpSplit> context,
                                                                         List<HttpSplit> checkpoint) {
        return new HttpEnumerator(context, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<HttpSplit> getSplitSerializer() {
        return HttpSplitSerializer.INSTANCE;
    }

    @Override
    public SimpleVersionedSerializer<List<HttpSplit>> getEnumeratorCheckpointSerializer() {
        return new EnumStateSerializer();
    }
}
