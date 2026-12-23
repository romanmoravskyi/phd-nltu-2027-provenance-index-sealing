package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import java.util.List;

/**
 * Enumerator of a parallelism-1 source without real splits. It would assign one placeholder split ("split-0") on
 * request, but the reader works without a split and never requests one. No checkpointed enumerator state.
 */
public class ScheduledControlSourceSplitEnumerator implements SplitEnumerator<ScheduledControlSourceSplit, Void> {

    private final SplitEnumeratorContext<ScheduledControlSourceSplit> context;
    private boolean assigned = false;

    public ScheduledControlSourceSplitEnumerator(SplitEnumeratorContext<ScheduledControlSourceSplit> context) {
        this.context = context;
    }

    @Override
    public void start() { }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) {
        if (!assigned) {
            context.assignSplit(new ScheduledControlSourceSplit("split-0"), subtaskId);
            assigned = true;
        }
    }

    @Override
    public void addSplitsBack(List<ScheduledControlSourceSplit> splits, int subtaskId) { }

    @Override
    public void addReader(int subtaskId) { }

    @Override
    public Void snapshotState(long checkpointId) {
        return null;
    }

    @Override
    public void close() { }
}
