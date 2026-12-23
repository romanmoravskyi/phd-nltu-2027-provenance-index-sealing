package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.episodeseal.EpisodeMode;
import org.romanmoravskyi.phd.usecases.episodeseal.model.EpisodeSummary;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Episode router: routes and shapes the provenance documents (dedup and detailed or summary tier), holds each
 * ended episode until its windows have fired, counts its documents and emits a summary.
 *
 * <p>It is chained to the window and the process function ({@link ChainingStrategy#ALWAYS}), and the sink
 * writer chains to it, so the window fire, the routing and the hand-over to the sink writer run in one call on
 * the task thread. The chain is a precondition of the correctness argument. The run script checks it in the plan of
 * the submitted job before it starts the load.
 *
 * <p><b>Drain.</b> The watermark that reaches this operator carries an episode number {@code n} (see
 * {@link EpisodeControlOperator}): every change up to {@code n} has happened and every tuple stamped with a
 * lower number already sits in a window. Those windows are processing-time windows, so they end at or before E,
 * the end of the window open at that moment. The router registers a processing-time timer at E. The window
 * operator's timers for the same windows are at E - 1, so they fire first, and their documents pass through this
 * operator into the sink writer before the timer runs. At the timer the router emits one
 * {@link EpisodeSummary} per ended episode (every episode below {@code n} not yet released, including episodes
 * with 0 documents) on {@link #SUMMARY_TAG}.
 *
 * <p><b>In-job assertion.</b> A document whose episode was already released means the drain argument failed;
 * the operator emits an {@code assert-fail} record and throws, which fails the task.
 *
 * <p><b>Restart.</b> Counts, the released bound and the pending releases are operator state. On restore every
 * pending release is re-armed at the end of the window open at restore: windows that ended during the outage
 * are restored with past-due timers and fire first.
 *
 * <p><b>Ids.</b> A detailed document's {@code _id} is {@code <runId>-<episodeSeq>-<sensorId>-<windowEnd>},
 * so a window re-fired after a restore overwrites its own document. Subgraph documents keep the content hash as
 * id; summary documents keep an auto id.
 *
 * <p><b>Naming.</b> With {@code episode.mode=naming} a detailed document goes to
 * {@code <episode.naming.prefix><episodeSeq>} (default {@code provenance-detailed-ep-}) instead of the alias.
 */
public class EpisodeRouterOperator extends AbstractStreamOperator<StorageDocument>
        implements OneInputStreamOperator<GraphProvenanceLog, StorageDocument> {

    private static final Logger LOG = LoggerFactory.getLogger(EpisodeRouterOperator.class);

    public static final OutputTag<EpisodeSummary> SUMMARY_TAG =
            new OutputTag<>("episode-summary", TypeInformation.of(EpisodeSummary.class));

    private final boolean dedupEnabled;
    private final int cacheMaxEntries;
    private final String detailedAlias;
    private final String summaryAlias;
    private final String subgraphsAlias;
    private final EpisodeMode mode;
    private final String namingPrefix;
    private final String runId;
    private final long windowSizeMs;

    private transient BoundedLruSet subgraphCache;
    private transient Counter dedupHits;
    private transient Counter dedupMisses;
    private transient Counter subgraphDocsWritten;
    private transient Counter refDocsWritten;
    private transient Counter fullDocsWritten;
    private transient Counter summariesEmitted;

    private transient ListState<RouterState> stateHandle;
    private transient RouterState st;

    public EpisodeRouterOperator(ParameterTool parameters) {
        this.dedupEnabled = parameters.getBoolean("dedup.enabled", true);
        this.cacheMaxEntries = parameters.getInt("dedup.cache.maxEntries", 10_000);
        this.detailedAlias = parameters.get("sink.opensearch.provenance.detailed.alias", "provenance-detailed-write");
        this.summaryAlias = parameters.get("sink.opensearch.provenance.summary.alias", "provenance-summary-write");
        this.subgraphsAlias = parameters.get("sink.opensearch.provenance.subgraphs.alias", "provenance-subgraphs-write");
        this.mode = EpisodeMode.parse(parameters.get("episode.mode"));
        this.namingPrefix = parameters.get("episode.naming.prefix", "provenance-detailed-ep-");
        this.runId = parameters.getRequired("run.id");
        this.windowSizeMs = parameters.getInt("processing.windows.size.seconds") * 1000L;
        this.chainingStrategy = ChainingStrategy.ALWAYS;
    }

    // ---- state -------------------------------------------------------------------------------------------

    /** Operator state of one router subtask (Kryo/POJO). */
    public static class RouterState implements Serializable {
        /** Every episode below this number has been released (summarized). */
        public int releasedUpTo = 0;
        /** Highest drain-signal value seen. */
        public long lastSignal = Long.MIN_VALUE;
        /** Detailed documents emitted per not-yet-released episode. */
        public HashMap<Integer, Long> counts = new HashMap<>();
        /** Pending releases: window end (epoch ms) -> highest signal value to release there. */
        public TreeMap<Long, Long> pending = new TreeMap<>();

        public RouterState() {
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        stateHandle = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("episode-router-state", RouterState.class));
        st = null;
        for (RouterState s : stateHandle.get()) {
            st = s;
        }
        if (st == null) {
            st = new RouterState();
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        stateHandle.update(List.of(st));
    }

    @Override
    public void open() throws Exception {
        super.open();
        subgraphCache = new BoundedLruSet(cacheMaxEntries);
        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();
        dedupHits = metricGroup.counter("dedupHits");
        dedupMisses = metricGroup.counter("dedupMisses");
        subgraphDocsWritten = metricGroup.counter("subgraphDocsWritten");
        refDocsWritten = metricGroup.counter("refDocsWritten");
        fullDocsWritten = metricGroup.counter("fullDocsWritten");
        summariesEmitted = metricGroup.counter("episodeSummariesEmitted");

        if (!st.pending.isEmpty()) {
            // Register every pending release again, at the end of the window open at restore.
            long now = getProcessingTimeService().getCurrentProcessingTime();
            long end = windowEndAt(now);
            long maxSignal = st.pending.values().stream().mapToLong(Long::longValue).max().orElse(Long.MIN_VALUE);
            st.pending.clear();
            st.pending.put(end, maxSignal);
            getProcessingTimeService().registerTimer(end, this::onRelease);
            LOG.info("EpisodeRouter {}: restored with a pending release up to signal {}, re-armed at {}",
                    subtask(), maxSignal, end);
        }
    }

    // ---- drain -------------------------------------------------------------------------------------------

    @Override
    public void processWatermark(Watermark mark) {
        long signal = mark.getTimestamp();
        if (signal <= st.lastSignal) {
            return;
        }
        st.lastSignal = signal;
        if (signal <= st.releasedUpTo) {
            return; // nothing below it is unreleased
        }
        long now = getProcessingTimeService().getCurrentProcessingTime();
        long end = windowEndAt(now);
        Long previous = st.pending.get(end);
        st.pending.put(end, previous == null ? signal : Math.max(previous, signal));
        if (previous == null) {
            getProcessingTimeService().registerTimer(end, this::onRelease);
        }
        LOG.info("EpisodeRouter {}: drain signal {} at {}, release at window end {}", subtask(), signal, now, end);
        // The signal is not forwarded: nothing downstream uses watermarks.
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus watermarkStatus) {
        // not forwarded
    }

    private void onRelease(long timerTime) {
        long upTo = Long.MIN_VALUE;
        long releaseEnd = timerTime;
        while (!st.pending.isEmpty() && st.pending.firstKey() <= timerTime) {
            Map.Entry<Long, Long> e = st.pending.pollFirstEntry();
            upTo = Math.max(upTo, e.getValue());
            releaseEnd = e.getKey();
        }
        if (upTo == Long.MIN_VALUE || upTo <= st.releasedUpTo) {
            return;
        }
        long now = getProcessingTimeService().getCurrentProcessingTime();
        int p = getRuntimeContext().getNumberOfParallelSubtasks();
        for (int k = st.releasedUpTo; k < upTo; k++) {
            Long docs = st.counts.remove(k);
            EpisodeSummary summary = EpisodeSummary.summary(k, subtask(), p, docs == null ? 0L : docs, releaseEnd, now);
            output.collect(SUMMARY_TAG, new StreamRecord<>(summary, releaseEnd));
            summariesEmitted.inc();
            LOG.info("EpisodeRouter {}: released {}", subtask(), summary);
        }
        st.releasedUpTo = (int) upTo;
    }

    long windowEndAt(long time) {
        return TimeWindow.getWindowStartWithOffset(time, 0L, windowSizeMs) + windowSizeMs;
    }

    private int subtask() {
        return getRuntimeContext().getIndexOfThisSubtask();
    }

    // ---- routing (dedup and tier choice, plus the episode hooks) -----------------------------------------

    @Override
    public void processElement(StreamRecord<GraphProvenanceLog> element) throws Exception {
        GraphProvenanceLog log = element.getValue();

        int episode = log.getEpisodeSeq();
        if (episode < st.releasedUpTo) {
            String detail = "document of released episode " + episode + " (released below " + st.releasedUpTo
                    + ") sensor=" + log.getSensorId() + " windowEnd=" + log.getWindowEnd() + " level=" + log.getProvenanceLevel();
            long now = getProcessingTimeService().getCurrentProcessingTime();
            output.collect(SUMMARY_TAG, new StreamRecord<>(EpisodeSummary.assertFail(episode, subtask(),
                    getRuntimeContext().getNumberOfParallelSubtasks(), detail, now)));
            LOG.error("EPISODE-SEAL {\"type\":\"assert-fail\",\"source\":\"router\",\"subtask\":{},\"detail\":\"{}\"}",
                    subtask(), detail);
            throw new IllegalStateException("Episode-seal in-job assertion failed: " + detail);
        }

        ProvenanceLevel level = log.getProvenanceLevel();
        if (level == null) {
            StorageHint hint = log.getStorageHint();
            if (hint != null) {
                level = hint.expectedLevel();
            }
        }
        if (level == null || level == ProvenanceLevel.NONE) {
            return;
        }
        switch (level) {
            case SUMMARY -> output.collect(new StreamRecord<>(summaryDocument(log)));
            case DETAILED -> routeDetailed(log);
            default -> {
            }
        }
    }

    private void routeDetailed(GraphProvenanceLog log) {
        String hash = log.getSharedSubgraphId();
        String target = mode == EpisodeMode.NAMING ? namingPrefix + log.getEpisodeSeq() : detailedAlias;
        String docId = runId + "-" + log.getEpisodeSeq() + "-" + log.getSensorId() + "-" + log.getWindowEnd();

        if (dedupEnabled && hash != null) {
            boolean hit = subgraphCache.get(hash) != null;
            if (hit) {
                dedupHits.inc();
            } else {
                dedupMisses.inc();
                output.collect(new StreamRecord<>(new StorageDocument(subgraphsAlias, hash, subgraphSource(log, hash))));
                subgraphDocsWritten.inc();
                subgraphCache.put(hash, Boolean.TRUE);
            }
            output.collect(new StreamRecord<>(new StorageDocument(target, docId, referenceDocSource(log, hash))));
            refDocsWritten.inc();
        } else {
            output.collect(new StreamRecord<>(new StorageDocument(target, docId, flatDocSource(log))));
            fullDocsWritten.inc();
        }
        st.counts.merge(log.getEpisodeSeq(), 1L, Long::sum);
    }

    private static Map<String, Object> subgraphSource(GraphProvenanceLog log, String hash) {
        Map<String, Object> source = new HashMap<>();
        source.put("subgraphId", hash);
        putLocationBlock(source, log.getJoinedMetadata());
        return source;
    }

    private static Map<String, Object> referenceDocSource(GraphProvenanceLog log, String hash) {
        Map<String, Object> source = perAlertCommon(log);
        source.put("sharedSubgraphRef", hash);
        Map<String, Object> provenance = new HashMap<>();
        provenance.put("readings", readings(log));
        source.put("provenance", provenance);
        return source;
    }

    private static Map<String, Object> flatDocSource(GraphProvenanceLog log) {
        Map<String, Object> source = perAlertCommon(log);
        source.put("sharedSubgraphId", log.getSharedSubgraphId());
        Map<String, Object> provenance = new HashMap<>();
        provenance.put("readings", readings(log));
        putLocationBlock(provenance, log.getJoinedMetadata());
        source.put("provenance", provenance);
        return source;
    }

    private StorageDocument summaryDocument(GraphProvenanceLog log) {
        Map<String, Object> source = new HashMap<>();
        source.put("sensorId", log.getSensorId());
        source.put("windowStart", log.getMinTimestamp());
        source.put("windowEnd", log.getMaxTimestamp());
        source.put("provenanceLevel", log.getProvenanceLevel() != null ? log.getProvenanceLevel().toString() : null);
        source.put("tupleCount", log.getTupleCount());
        Map<String, Object> summary = new HashMap<>();
        summary.put("tupleCount", log.getSummaryProvenance() != null
                ? log.getSummaryProvenance().getTupleCount()
                : log.getTupleCount());
        source.put("summary", summary);
        return new StorageDocument(summaryAlias, null, source);
    }

    private static Map<String, Object> perAlertCommon(GraphProvenanceLog log) {
        Map<String, Object> source = new HashMap<>();
        source.put("alertId", log.getAlertId());
        source.put("sensorId", log.getSensorId());
        source.put("timestamp", log.getTimestamp());
        source.put("windowStart", log.getMinTimestamp());
        source.put("windowEnd", log.getMaxTimestamp());
        source.put("provenanceLevel", log.getProvenanceLevel() != null ? log.getProvenanceLevel().toString() : null);
        source.put("parentRefs", log.getParentRefs());
        source.put("tupleCount", log.getTupleCount());
        source.put("kind", log.getKind() != null ? log.getKind().toString() : null);
        source.put("depth", log.getDepth());
        source.put("fanIn", log.getFanIn());
        // The episode of the window this document belongs to.
        source.put("episodeSeq", log.getEpisodeSeq());
        return source;
    }

    private static List<Map<String, Object>> readings(GraphProvenanceLog log) {
        List<Map<String, Object>> readings = new ArrayList<>();
        if (log.getDetailedProvenance() != null) {
            for (GraphProvenanceLog.ReadingRef ref : log.getDetailedProvenance()) {
                Map<String, Object> item = new HashMap<>();
                item.put("uid", ref.getUid());
                item.put("timestamp", ref.getTimestamp());
                item.put("value", ref.getValue());
                readings.add(item);
            }
        }
        return readings;
    }

    private static void putLocationBlock(Map<String, Object> target, JoinedMetadata block) {
        if (block == null) {
            return;
        }
        target.put("locationId", block.getLocationId());
        target.put("locationName", block.getLocationName());
        target.put("region", block.getRegion());
        target.put("facilityType", block.getFacilityType());
        target.put("geohash", block.getGeohash());
        target.put("firmwareVersion", block.getFirmwareVersion());
        target.put("updatedAt", block.getUpdatedAt());
    }

    private static final class BoundedLruSet extends LinkedHashMap<String, Boolean> {
        private final int maxEntries;

        private BoundedLruSet(int maxEntries) {
            super(16, 0.75f, true);
            this.maxEntries = maxEntries;
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > maxEntries;
        }
    }
}
