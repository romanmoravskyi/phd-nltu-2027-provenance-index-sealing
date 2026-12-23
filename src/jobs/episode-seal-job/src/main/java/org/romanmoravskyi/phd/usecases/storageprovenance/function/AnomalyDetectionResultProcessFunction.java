package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.storageprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * Emits the aggregated result of every window (main output). For an anomalous window it also emits an
 * {@link AnomalyAlert} (Kafka side output) and a {@link GraphProvenanceLog} (provenance side output). The alert is
 * emitted at every level, so the business result does not depend on the capture level; the provenance log is
 * emitted only for DETAILED / SUMMARY (at NONE nothing is captured, so nothing is stored).
 *
 * <p>The detailed lineage lives in the transient {@code aggregateListProvenance}, which survives the (chained)
 * window&rarr;process edge; everything the router needs is copied here into the {@link GraphProvenanceLog}'s own
 * non-transient fields so it is self-contained on the wire.
 */
public class AnomalyDetectionResultProcessFunction extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    private transient Counter anomalyCounter;

    @Override
    public void open(Configuration parameters) {
        anomalyCounter = getRuntimeContext().getMetricGroup().counter("anomalyCount");
    }

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {
        long currentTimestamp = System.currentTimeMillis();

        if (value.isAnomalyDetected()) {
            anomalyCounter.inc();

            String alertUID = UUID.randomUUID().toString();
            value.setAlertId(alertUID);

            ProvenanceLevel provenanceLevel = value.getProvenanceLevel();

            if (provenanceLevel != ProvenanceLevel.NONE) {
                GraphProvenanceLog log = buildProvenanceLog(value, alertUID, currentTimestamp, provenanceLevel);
                // The episode number and window end travel with the log to the router.
                log.setEpisodeSeq(value.getEpisodeSeq());
                Long windowMaxTimestamp = ctx.timestamp();
                log.setWindowEnd(windowMaxTimestamp != null ? windowMaxTimestamp + 1 : -1L);
                ctx.output(OutputTags.DETAILED_PROVENANCE, log);
            }

            ctx.output(OutputTags.ANOMALY_ALERT, new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }

    private GraphProvenanceLog buildProvenanceLog(AnomalyDetectionResult value, String alertUID, long timestamp, ProvenanceLevel provenanceLevel) {
        GraphUrdData graph = value.getUrdData();
        ProvenanceGraphMeta meta = graph.getGraphMetadata();

        GraphProvenanceLog log = new GraphProvenanceLog();
        log.setAlertId(alertUID);
        log.setSensorId(value.getKey());
        log.setTimestamp(timestamp);
        log.setMinTimestamp(value.getMinTimestamp());
        log.setMaxTimestamp(value.getMaxTimestamp());
        log.setProvenanceLevel(provenanceLevel);
        log.setParentRefs(graph.getParentRefs());
        log.setKind(graph.getKind());
        if (meta != null) {
            log.setSharedSubgraphId(meta.getSharedSubgraphId());
            log.setDepth(meta.getDepth());
            log.setFanIn(meta.getFanIn());
        }

        // The StorageHint stamped on the readings by the episode control operator is captured from a
        // representative reading below (DETAILED) or derived from the level as a fallback. The router uses it
        // only when the level is absent.
        StorageHint capturedHint = null;

        switch (provenanceLevel) {
            case DETAILED -> {
                List<GraphProvenanceLog.ReadingRef> refs = new ArrayList<>();
                // Capture one representative shared block: all readings of one sensor in one window
                // carry the same location metadata, so the first non-pending reading suffices. The
                // router materializes the content-addressed subgraph doc from it (dedup on) or embeds
                // it inline (dedup off), so it must reach the router on GraphProvenanceLog's own fields.
                JoinedMetadata sharedBlock = null;
                Collection<UrdTuple> detailed = graph.getAggregateListProvenance();
                if (detailed != null) {
                    for (UrdTuple tuple : detailed) {
                        EnrichedSensorReading reading = (EnrichedSensorReading) tuple;
                        refs.add(new GraphProvenanceLog.ReadingRef(reading.getUID(), reading.getTimestamp(), reading.getValue()));
                        if (sharedBlock == null && reading.getJoinedMetadata() != null) {
                            sharedBlock = reading.getJoinedMetadata();
                        }
                        if (capturedHint == null && reading.getStorageHint() != null) {
                            capturedHint = reading.getStorageHint();
                        }
                    }
                }
                log.setDetailedProvenance(refs);
                log.setTupleCount(refs.size());
                if (sharedBlock != null) {
                    // Keep the hash consistent with the embedded content: the router uses
                    // sharedSubgraphId as the subgraph doc's _id and joinedMetadata as its body, so both
                    // must come from the same snapshot (defends against a mid-window metadata version change).
                    log.setJoinedMetadata(sharedBlock);
                    log.setSharedSubgraphId(sharedBlock.getSharedSubgraphId());
                }
            }
            case SUMMARY -> {
                SummaryProvenance summary = graph.getSummaryProvenance();
                log.setSummaryProvenance(summary);
                log.setTupleCount(summary != null ? summary.getTupleCount() : 0);
            }
            default -> {
                // NONE is filtered out before this method is reached.
            }
        }

        // Stamp the data-plane hint: the propagated reading hint when available, else derived from the level.
        log.setStorageHint(capturedHint != null ? capturedHint : StorageHint.fromLevel(provenanceLevel));

        return log;
    }
}
