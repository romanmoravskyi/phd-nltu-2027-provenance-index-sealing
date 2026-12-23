package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.SourceSplit;

/**
 * Placeholder split type for {@link ScheduledControlSource}: the source is parallelism-1 and carries no
 * partitionable work, so the split is a bare id and the reader never requests it.
 */
public record ScheduledControlSourceSplit(String splitId) implements SourceSplit {
}
