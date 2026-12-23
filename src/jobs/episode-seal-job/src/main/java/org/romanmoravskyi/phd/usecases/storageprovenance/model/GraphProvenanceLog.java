package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;

import java.io.Serializable;
import java.util.List;

/**
 * Sink-bound provenance record for one anomalous window.
 *
 * <p>Every field is explicit and non-transient so nothing is lost if operator chaining breaks (a
 * {@code rebalance}, a parallelism change, or the side-output&rarr;sink edge not chaining). In particular,
 * {@code UrdData.aggregateListProvenance} is transient and survives the window&rarr;process edge only by
 * chaining; {@code AnomalyDetectionResultProcessFunction} copies what it needs out of the aggregate's
 * {@link GraphUrdData} into the fields below, so this record is self-contained on the wire.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class GraphProvenanceLog implements Serializable {

    private String alertId;
    private String sensorId;
    private long timestamp;

    private long minTimestamp;
    private long maxTimestamp;

    private ProvenanceLevel provenanceLevel;

    private List<Long> parentRefs;
    private String sharedSubgraphId;
    private GraphTupleKind kind;
    private int depth;
    private int fanIn;
    private int tupleCount;
    /** Episode of the window's first tuple. */
    private int episodeSeq;
    /**
     * The window end in epoch ms, from the window result's record timestamp (window max timestamp + 1). The tuple
     * times above cannot give it.
     */
    private long windowEnd;

    /**
     * Storage hint propagated from the {@link EnrichedSensorReading}s that fed this window. The router treats
     * {@code provenanceLevel} as authoritative and consults this only as a fallback when the level is absent.
     */
    private StorageHint storageHint;

    /** DETAILED payload: minimal per-reading lineage copied out of the transient window list. */
    private List<ReadingRef> detailedProvenance;

    /**
     * DETAILED payload: the shared location/metadata block content for this window's sensor (a representative
     * {@link JoinedMetadata} snapshot copied out of the detailed window list), or {@code null} when metadata had
     * not yet joined (metadata-pending) or at SUMMARY. The router either factors this content out into a
     * content-addressed subgraph doc (dedup on, {@code _id = sharedSubgraphId}) or embeds it inline (dedup off).
     * {@code sharedSubgraphId} is kept consistent with this block's own hash so the doc is self-describing.
     */
    private JoinedMetadata joinedMetadata;

    /** SUMMARY payload: tuple count only. */
    private SummaryProvenance summaryProvenance;

    /** Lightweight, self-contained copy of one contributing reading (no {@link GraphUrdData} dragged along). */
    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @ToString
    public static class ReadingRef implements Serializable {
        private long uid;
        private long timestamp;
        private double value;
    }
}
