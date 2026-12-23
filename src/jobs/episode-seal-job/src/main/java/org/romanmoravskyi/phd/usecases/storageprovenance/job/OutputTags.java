package org.romanmoravskyi.phd.usecases.storageprovenance.job;

import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;

/**
 * Side-output tags. {@code DETAILED_PROVENANCE} carries the graph provenance log for both DETAILED and SUMMARY
 * levels (NONE emits nothing): the name marks the "not NONE" provenance branch and does not exclude SUMMARY logs.
 */
public class OutputTags {
    public static final OutputTag<AnomalyAlert> ANOMALY_ALERT = new OutputTag<>("anomaly-alert") {};
    public static final OutputTag<GraphProvenanceLog> DETAILED_PROVENANCE = new OutputTag<>("detailed-provenance") {};
}
