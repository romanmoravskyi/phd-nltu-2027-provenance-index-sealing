package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.romanmoravskyi.phd.usecases.episodeseal.EpisodeMode;
import org.romanmoravskyi.phd.usecases.episodeseal.model.EpisodeSummary;
import org.romanmoravskyi.phd.usecases.episodeseal.store.EpisodeStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Sealing step: closes the detailed index of an ended episode. Parallelism 1, fed by the router summaries.
 *
 * <p><b>Collect.</b> An episode is complete when a summary from every router subtask has arrived.
 *
 * <p><b>Gate.</b> The sealer waits for a completed checkpoint whose snapshot at the sealer ran after the
 * last summary of the episode arrived and at least {@code episode.seal.gate.offset.ms} (2 s) after the latest
 * window end E of the summaries. Why this is enough: a summary that reached the sealer before its own snapshot
 * of checkpoint c travelled ahead of the router subtask's barrier c on the same channel, so that subtask started
 * checkpoint c after it emitted the summary, hence after the episode's documents passed into the chained sink
 * writer; the writer flushes and waits for every pending bulk response before the barrier
 * ({@code Opensearch2Writer#flush}), and a failed item fails the task. Completion of c therefore means the store
 * acknowledged every document of the episode. This holds for aligned and unaligned checkpoints alike and needs
 * no clock agreement between hosts. The 2 s offset is an additional fixed margin.
 *
 * <p><b>Quiet interval.</b> The sealer acts only before E + {@code episode.seal.quiet.ms} (55 s): no
 * detailed document is in flight there, because any document the checkpoint does not cover is emitted at E + 60 s
 * or later. It refreshes, counts by index and episode, and: if the index holds only this episode (and earlier
 * deferred ones) and the store count is at least the job count, it rolls the alias over (only if the alias still
 * writes to that index), sets the write block and force-merges to one segment. If the index also holds a later
 * episode, the episode is deferred and sealed together with the later one. If the store count is short, it waits for
 * the next completed checkpoint and repeats. If the interval has passed, it waits for a qualifying checkpoint after
 * the next window end and repeats. It never blocks an index it has not counted and never gives up: a failed store
 * call fails the task. Only a failed log write and a force-merge that outlasts the client timeout do not.
 *
 * <p><b>Restart.</b> State holds the summaries and each episode's status. A replayed seal finds the
 * rollover done (the alias no longer writes to the index) and skips it; block and merge are idempotent.
 * {@code test.crash.after.rollover.episode} throws once, after this attempt's own rollover and before the
 * block: the replay skips the rollover, so it does not throw again.
 *
 * <p><b>Assertions.</b> Each of these fails the task: an {@code assert-fail} record from a router; a second summary
 * from the same subtask with a different count; a new summary after the episode is complete; and, in seal mode, a
 * document of a sealed or empty episode outside its sealed indices, a changed count of a sealed episode, or an
 * earlier episode in the index that was not deferred.
 *
 * <p>Every event goes to the log index ({@code episode-seal-log}) and to the task log as a line starting
 * {@code EPISODE-SEAL }. In {@code naming} and {@code off} mode it collects, gates and counts the same way but
 * takes no action (type {@code count}).
 */
public class EpisodeSealer extends AbstractStreamOperator<Void> implements OneInputStreamOperator<EpisodeSummary, Void> {

    private static final Logger LOG = LoggerFactory.getLogger(EpisodeSealer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    static final String COLLECTING = "COLLECTING";
    static final String WAIT = "WAIT";
    static final String READY = "READY";
    static final String DEFERRED = "DEFERRED";
    static final String SEALED = "SEALED";
    static final String EMPTY = "EMPTY";
    static final String COUNTED = "COUNTED";

    private final EpisodeMode mode;
    private final String runId;
    private final long windowSizeMs;
    private final long gateOffsetMs;
    private final long quietMs;
    private final int crashAfterRolloverEpisode;
    private final EpisodeStore store;

    private transient ListState<SealerState> stateHandle;
    private transient SealerState st;
    /** checkpoint id -> {snapshot time, event number}; not checkpointed (a restored job needs new snapshots). */
    private transient TreeMap<Long, long[]> snapshots;
    private transient long events;
    private transient Counter sealsDone;

    public EpisodeSealer(ParameterTool p, EpisodeStore store) {
        this.mode = EpisodeMode.parse(p.get("episode.mode"));
        this.runId = p.getRequired("run.id");
        this.windowSizeMs = p.getInt("processing.windows.size.seconds") * 1000L;
        this.gateOffsetMs = p.getLong("episode.seal.gate.offset.ms", 2_000L);
        this.quietMs = p.getLong("episode.seal.quiet.ms", 55_000L);
        this.crashAfterRolloverEpisode = p.getInt("test.crash.after.rollover.episode", -1);
        this.store = store;
    }

    // ---- state -------------------------------------------------------------------------------------------

    public static class Track implements Serializable {
        public int episodeSeq;
        public String status = COLLECTING;
        public int numSubtasks;
        public long jobCount;
        /** Reference window end E (epoch ms): the latest summary window end, moved on a requeue. */
        public long refEnd;
        /** The gating snapshot must run at or after this time. */
        public long notBefore;
        /** The gating snapshot must come after this event number. */
        public long completeEvent;
        public long gateCheckpoint = -1;
        public long gateSnapshotAt;
        public int attempts;
        public long storeCount;
        public ArrayList<String> indices = new ArrayList<>();
        public int closedWith = -1;

        public Track() {
        }
    }

    public static class SealerState implements Serializable {
        public HashMap<Integer, HashMap<Integer, EpisodeSummary>> summaries = new HashMap<>();
        public TreeMap<Integer, Track> tracks = new TreeMap<>();

        public SealerState() {
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        stateHandle = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("episode-sealer-state", SealerState.class));
        st = null;
        for (SealerState s : stateHandle.get()) {
            st = s;
        }
        if (st == null) {
            st = new SealerState();
        }
        // Events restart at 0: everything restored arrived before any snapshot taken from now on.
        for (Track t : st.tracks.values()) {
            t.completeEvent = 0;
        }
        snapshots = new TreeMap<>();
        events = 0;
    }

    @Override
    public void open() throws Exception {
        super.open();
        store.open();
        sealsDone = getRuntimeContext().getMetricGroup().counter("episodeSeals");
        boolean replay = st.tracks.values().stream().anyMatch(t -> READY.equals(t.status));
        if (replay) {
            LOG.info("EpisodeSealer: restored with gated episodes, replaying the seal step");
            getProcessingTimeService().registerTimer(now(), t -> runSeals());
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        snapshots.put(context.getCheckpointId(), new long[]{now(), ++events});
        stateHandle.update(List.of(st));
    }

    @Override
    public void processWatermark(Watermark mark) {
        // not used
    }

    // ---- collect -----------------------------------------------------------------------------------------

    @Override
    public void processElement(StreamRecord<EpisodeSummary> element) throws Exception {
        EpisodeSummary s = element.getValue();
        if (EpisodeSummary.TYPE_ASSERT_FAIL.equals(s.type)) {
            assertFail("router", s.episodeSeq, s.detail + " (router subtask " + s.subtask + ")");
        }

        HashMap<Integer, EpisodeSummary> perSubtask = st.summaries.computeIfAbsent(s.episodeSeq, k -> new HashMap<>());
        EpisodeSummary existing = perSubtask.get(s.subtask);
        if (existing != null) {
            if (existing.docsEmitted == s.docsEmitted) {
                return; // re-send with the same count
            }
            assertFail("sealer", s.episodeSeq, "second summary from subtask " + s.subtask + " with a different count: "
                    + existing.docsEmitted + " then " + s.docsEmitted);
        }
        Track t = st.tracks.computeIfAbsent(s.episodeSeq, k -> {
            Track n = new Track();
            n.episodeSeq = k;
            return n;
        });
        if (!COLLECTING.equals(t.status)) {
            assertFail("sealer", s.episodeSeq, "summary from subtask " + s.subtask + " after the episode reached " + t.status);
        }
        perSubtask.put(s.subtask, s);

        Map<String, Object> doc = base("summary", s.episodeSeq);
        doc.put("subtask", s.subtask);
        doc.put("numSubtasks", s.numSubtasks);
        doc.put("docsEmitted", s.docsEmitted);
        doc.put("windowEnd", s.windowEnd);
        doc.put("emittedAt", s.emittedAt);
        emit(runId + "-summary-" + s.episodeSeq + "-" + s.subtask, doc);

        if (perSubtask.size() >= s.numSubtasks) {
            t.numSubtasks = s.numSubtasks;
            t.jobCount = perSubtask.values().stream().mapToLong(x -> x.docsEmitted).sum();
            t.refEnd = perSubtask.values().stream().mapToLong(x -> x.windowEnd).max().orElse(0L);
            t.notBefore = t.refEnd + gateOffsetMs;
            t.completeEvent = ++events;
            t.status = WAIT;
            LOG.info("EpisodeSealer: episode {} complete, jobCount={}, E={}", t.episodeSeq, t.jobCount, t.refEnd);
        }
    }

    // ---- gate --------------------------------------------------------------------------------------------

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
        long[] snap = snapshots.get(checkpointId);
        snapshots.headMap(checkpointId, true).clear();
        if (snap == null) {
            return;
        }
        boolean gated = false;
        for (Track t : st.tracks.values()) {
            if (WAIT.equals(t.status) && snap[1] > t.completeEvent && snap[0] >= t.notBefore) {
                t.status = READY;
                t.gateCheckpoint = checkpointId;
                t.gateSnapshotAt = snap[0];
                gated = true;
            }
        }
        if (gated) {
            // Act on the task thread through a timer, so an exception fails the task.
            getProcessingTimeService().registerTimer(now(), x -> runSeals());
        }
    }

    // ---- seal --------------------------------------------------------------------------------------------

    void runSeals() throws Exception {
        for (Track t : new ArrayList<>(st.tracks.values())) {
            if (isClosed(t)) {
                continue;
            }
            if (!READY.equals(t.status)) {
                break; // episodes are acted on in order
            }
            sealOne(t);
            if (!isClosed(t)) {
                break;
            }
        }
    }

    private static boolean isClosed(Track t) {
        return SEALED.equals(t.status) || EMPTY.equals(t.status) || COUNTED.equals(t.status) || DEFERRED.equals(t.status);
    }

    private void sealOne(Track t) throws Exception {
        long start = now();
        int k = t.episodeSeq;
        if (start > t.refEnd + quietMs) {
            requeue(t, start, "requeue", "quiet interval passed (now " + start + " > E " + t.refEnd + " + " + quietMs + ")");
            return;
        }

        store.refresh();
        Map<String, Map<Integer, Long>> counts = store.countByIndexAndEpisode();
        if (mode == EpisodeMode.SEAL) {
            checkClosedEpisodes(counts);
        }

        TreeSet<String> indices = new TreeSet<>();
        long storeCount = 0;
        for (Map.Entry<String, Map<Integer, Long>> e : counts.entrySet()) {
            Long c = e.getValue().get(k);
            if (c != null && c > 0) {
                indices.add(e.getKey());
                storeCount += c;
            }
        }

        if (storeCount < t.jobCount) {
            Map<String, Object> doc = base("count-short", k);
            doc.put("jobCount", t.jobCount);
            doc.put("storeCount", storeCount);
            doc.put("counts", counts);
            emit(runId + "-count-short-" + k + "-" + t.attempts, doc);
            // Wait for the next completed checkpoint; E stays, so the quiet-interval rule still applies.
            t.attempts++;
            t.status = WAIT;
            t.notBefore = start;
            t.completeEvent = events;
            return;
        }

        if (mode != EpisodeMode.SEAL) {
            t.status = COUNTED;
            t.storeCount = storeCount;
            t.indices = new ArrayList<>(indices);
            Map<String, Object> doc = base("count", k);
            doc.put("indices", t.indices);
            doc.put("jobCount", t.jobCount);
            doc.put("storeCount", storeCount);
            doc.put("perIndex", perIndex(counts, k));
            doc.put("checkpointId", t.gateCheckpoint);
            doc.put("gateSnapshotAt", t.gateSnapshotAt);
            doc.put("refEnd", t.refEnd);
            emit(runId + "-count-" + k, doc);
            return;
        }

        if (storeCount == 0) {
            t.status = EMPTY;
            Map<String, Object> doc = base("empty", k);
            doc.put("jobCount", t.jobCount);
            doc.put("checkpointId", t.gateCheckpoint);
            emit(runId + "-empty-" + k, doc);
            return;
        }

        int later = -1;
        TreeSet<Integer> earlier = new TreeSet<>();
        for (String idx : indices) {
            for (Map.Entry<Integer, Long> e : counts.get(idx).entrySet()) {
                if (e.getValue() <= 0) {
                    continue;
                }
                if (e.getKey() > k) {
                    later = Math.max(later, e.getKey());
                } else if (e.getKey() < k) {
                    earlier.add(e.getKey());
                }
            }
        }
        if (later >= 0) {
            t.status = DEFERRED;
            t.closedWith = later;
            Map<String, Object> doc = base("deferred", k);
            doc.put("indices", new ArrayList<>(indices));
            doc.put("laterEpisode", later);
            doc.put("jobCount", t.jobCount);
            doc.put("storeCount", storeCount);
            emit(runId + "-deferred-" + k, doc);
            return;
        }
        for (int j : earlier) {
            Track tj = st.tracks.get(j);
            if (tj == null || !DEFERRED.equals(tj.status)) {
                assertFail("sealer", k, "index " + indices + " holds episode " + j + " in status "
                        + (tj == null ? "unknown" : tj.status));
            }
        }

        // Act: rollover only if the alias still writes to the index, then block, then merge.
        String writeIndex = store.writeIndex();
        Long rolloverAt = null;
        boolean rolledHere = false;
        for (String idx : indices) {
            if (idx.equals(writeIndex)) {
                String old = store.rollover();
                if (!idx.equals(old)) {
                    throw new IllegalStateException("rollover rolled '" + old + "', expected '" + idx + "'");
                }
                rolloverAt = now();
                rolledHere = true;
            }
        }
        if (rolledHere && crashAfterRolloverEpisode == k) {
            Map<String, Object> doc = base("test-crash", k);
            doc.put("indices", new ArrayList<>(indices));
            emit(runId + "-test-crash-" + k, doc);
            throw new RuntimeException("test.crash.after.rollover.episode=" + k + ": crash after rollover, before block");
        }
        for (String idx : indices) {
            store.blockWrites(idx);
        }
        long blockAt = now();
        for (String idx : indices) {
            store.forceMergeToOneSegment(idx);
        }
        long mergeAt = now();

        List<Integer> episodes = new ArrayList<>(earlier);
        episodes.add(k);
        for (int j : episodes) {
            Track tj = st.tracks.get(j);
            tj.status = SEALED;
            tj.indices = new ArrayList<>(indices);
            tj.storeCount = 0;
            for (String idx : indices) {
                tj.storeCount += counts.get(idx).getOrDefault(j, 0L);
            }
            tj.closedWith = k;
        }
        sealsDone.inc();

        Map<String, Object> doc = base("seal", k);
        doc.put("episodes", episodes);
        doc.put("indices", new ArrayList<>(indices));
        doc.put("index", indices.size() == 1 ? indices.first() : null);
        doc.put("jobCount", episodes.stream().mapToLong(j -> st.tracks.get(j).jobCount).sum());
        doc.put("storeCount", episodes.stream().mapToLong(j -> st.tracks.get(j).storeCount).sum());
        doc.put("perIndex", perIndex(counts, k));
        doc.put("checkpointId", t.gateCheckpoint);
        doc.put("gateSnapshotAt", t.gateSnapshotAt);
        doc.put("refEnd", t.refEnd);
        doc.put("sealStartAt", start);
        doc.put("rolloverAt", rolloverAt);
        doc.put("rolledOverHere", rolledHere);
        doc.put("blockAt", blockAt);
        doc.put("mergeAt", mergeAt);
        doc.put("attempts", t.attempts);
        emit(runId + "-seal-" + k, doc);
    }

    /** The quiet interval passed: wait for a checkpoint 2 s after the next window end and repeat. */
    private void requeue(Track t, long now, String type, String why) {
        t.attempts++;
        t.status = WAIT;
        t.refEnd = windowEndAt(now);
        t.notBefore = t.refEnd + gateOffsetMs;
        t.completeEvent = events;
        Map<String, Object> doc = base(type, t.episodeSeq);
        doc.put("reason", why);
        doc.put("newRefEnd", t.refEnd);
        emit(runId + "-" + type + "-" + t.episodeSeq + "-" + t.attempts, doc);
    }

    /** Seal mode: a document of a sealed or empty episode outside what was sealed means a late or foreign write. */
    private void checkClosedEpisodes(Map<String, Map<Integer, Long>> counts) {
        for (Track tj : st.tracks.values()) {
            boolean sealed = SEALED.equals(tj.status);
            boolean empty = EMPTY.equals(tj.status);
            if (!sealed && !empty) {
                continue;
            }
            long total = 0;
            for (Map.Entry<String, Map<Integer, Long>> e : counts.entrySet()) {
                long c = e.getValue().getOrDefault(tj.episodeSeq, 0L);
                if (c > 0 && !tj.indices.contains(e.getKey())) {
                    assertFail("sealer", tj.episodeSeq, c + " documents of closed episode " + tj.episodeSeq
                            + " in index " + e.getKey() + " (sealed in " + tj.indices + ")");
                }
                total += c;
            }
            if (sealed && total != tj.storeCount) {
                assertFail("sealer", tj.episodeSeq, "closed episode " + tj.episodeSeq + " now counts " + total
                        + ", sealed with " + tj.storeCount);
            }
        }
    }

    private static Map<String, Long> perIndex(Map<String, Map<Integer, Long>> counts, int k) {
        Map<String, Long> out = new TreeMap<>();
        for (Map.Entry<String, Map<Integer, Long>> e : counts.entrySet()) {
            Long c = e.getValue().get(k);
            if (c != null && c > 0) {
                out.put(e.getKey(), c);
            }
        }
        return out;
    }

    private void assertFail(String source, int episode, String detail) {
        Map<String, Object> doc = base("assert-fail", episode);
        doc.put("source", source);
        doc.put("detail", detail);
        emit(runId + "-assert-fail-" + episode + "-" + now(), doc);
        throw new IllegalStateException("Episode-seal in-job assertion failed: " + detail);
    }

    private Map<String, Object> base(String type, int episode) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("type", type);
        doc.put("runId", runId);
        doc.put("mode", mode.name().toLowerCase());
        doc.put("episodeSeq", episode);
        doc.put("at", now());
        return doc;
    }

    private void emit(String id, Map<String, Object> doc) {
        try {
            LOG.info("EPISODE-SEAL {}", MAPPER.writeValueAsString(doc));
        } catch (Exception e) {
            LOG.info("EPISODE-SEAL {}", doc);
        }
        store.log(id, doc);
    }

    private long now() {
        return getProcessingTimeService().getCurrentProcessingTime();
    }

    long windowEndAt(long time) {
        return TimeWindow.getWindowStartWithOffset(time, 0L, windowSizeMs) + windowSizeMs;
    }

    /** Test access. */
    SealerState state() {
        return st;
    }
}
