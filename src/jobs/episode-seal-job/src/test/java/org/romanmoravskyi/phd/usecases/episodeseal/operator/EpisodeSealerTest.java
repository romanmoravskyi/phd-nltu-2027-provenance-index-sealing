package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.usecases.episodeseal.model.EpisodeSummary;
import org.romanmoravskyi.phd.usecases.episodeseal.store.EpisodeStore;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The sealer: checkpoint gate, count, rollover, write block, merge and restart rules. */
class EpisodeSealerTest {

    private static final long MIN = 60_000L;

    /** In-memory store: index -> (episode -> count), one rollover alias. */
    static final class FakeStore implements EpisodeStore {
        final Map<String, Map<Integer, Long>> docs = new TreeMap<>();
        String write = "provenance-detailed-000001";
        int generation = 1;
        final Set<String> blocked = new HashSet<>();
        final Set<String> merged = new HashSet<>();
        final List<String> calls = new ArrayList<>();
        final List<Map<String, Object>> logs = new ArrayList<>();

        FakeStore() {
            docs.put(write, new TreeMap<>());
        }

        void add(int episode, long n) {
            docs.get(write).merge(episode, n, Long::sum);
        }

        @Override
        public void refresh() {
            calls.add("refresh");
        }

        @Override
        public Map<String, Map<Integer, Long>> countByIndexAndEpisode() {
            calls.add("count");
            Map<String, Map<Integer, Long>> copy = new TreeMap<>();
            docs.forEach((k, v) -> copy.put(k, new TreeMap<>(v)));
            return copy;
        }

        @Override
        public String writeIndex() {
            calls.add("writeIndex");
            return write;
        }

        @Override
        public String rollover() {
            calls.add("rollover " + write);
            String old = write;
            generation++;
            write = String.format("provenance-detailed-%06d", generation);
            docs.put(write, new TreeMap<>());
            return old;
        }

        @Override
        public void blockWrites(String index) {
            calls.add("block " + index);
            blocked.add(index);
        }

        @Override
        public void forceMergeToOneSegment(String index) {
            calls.add("merge " + index);
            merged.add(index);
        }

        @Override
        public void log(String id, Map<String, Object> document) {
            logs.add(document);
        }

        List<Map<String, Object>> logs(String type) {
            List<Map<String, Object>> out = new ArrayList<>();
            for (Map<String, Object> d : logs) {
                if (type.equals(d.get("type"))) {
                    out.add(d);
                }
            }
            return out;
        }
    }

    private static ParameterTool params(String mode, Integer crashEpisode) {
        Map<String, String> m = new HashMap<>(Map.of(
                "run.id", "run1",
                "episode.mode", mode,
                "processing.windows.size.seconds", "60"));
        if (crashEpisode != null) {
            m.put("test.crash.after.rollover.episode", crashEpisode.toString());
        }
        return ParameterTool.fromMap(m);
    }

    private static OneInputStreamOperatorTestHarness<EpisodeSummary, Void> harness(FakeStore store, String mode, Integer crash)
            throws Exception {
        return new OneInputStreamOperatorTestHarness<>(new EpisodeSealer(params(mode, crash), store));
    }

    private static void summary(OneInputStreamOperatorTestHarness<EpisodeSummary, Void> h, int ep, int subtask, long docs, long windowEnd)
            throws Exception {
        h.processElement(new StreamRecord<>(EpisodeSummary.summary(ep, subtask, 2, docs, windowEnd, windowEnd)));
    }

    /** Snapshot at the test harness's current time, complete it, and let the seal timer run. */
    private static void checkpoint(OneInputStreamOperatorTestHarness<EpisodeSummary, Void> h, long id) throws Exception {
        h.snapshot(id, h.getProcessingTime());
        h.notifyOfCompletedCheckpoint(id);
        h.setProcessingTime(h.getProcessingTime() + 1);
    }

    @Test
    void sealsOnlyAfterAllSubtasksAndAQualifyingCheckpoint() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        store.add(2, 30);

        h.setProcessingTime(3 * MIN + 100);
        summary(h, 2, 0, 10, 3 * MIN);
        checkpoint(h, 1);                                   // only one of two subtasks
        assertFalse(store.calls.contains("count"));

        summary(h, 2, 1, 20, 3 * MIN);
        checkpoint(h, 2);                                   // all summaries, but snapshot < E + 2 s
        assertFalse(store.calls.contains("count"));

        h.setProcessingTime(3 * MIN + 2_000);
        checkpoint(h, 3);
        assertEquals(List.of("refresh", "count", "writeIndex", "rollover provenance-detailed-000001",
                "block provenance-detailed-000001", "merge provenance-detailed-000001"), store.calls);
        Map<String, Object> seal = store.logs("seal").get(0);
        assertEquals(30L, seal.get("jobCount"));
        assertEquals(30L, seal.get("storeCount"));
        assertEquals("provenance-detailed-000001", seal.get("index"));
        assertEquals(3L, seal.get("checkpointId"));
        assertEquals(2, store.logs("summary").size());
        h.close();
    }

    @Test
    void checkpointSnapshottedBeforeTheLastSummaryDoesNotGate() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        store.add(2, 2);
        h.setProcessingTime(3 * MIN + 5_000);
        summary(h, 2, 0, 1, 3 * MIN);
        h.snapshot(1, h.getProcessingTime());               // barrier reached the sealer first
        summary(h, 2, 1, 1, 3 * MIN);                       // last summary arrives after its snapshot
        h.notifyOfCompletedCheckpoint(1);
        h.setProcessingTime(h.getProcessingTime() + 1);
        assertFalse(store.calls.contains("count"));
        checkpoint(h, 2);
        assertTrue(store.blocked.contains("provenance-detailed-000001"));
        h.close();
    }

    @Test
    void emptyEpisodeIsNotSealedAndIndexWithALaterEpisodeIsDeferredThenSealedTogether() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        h.setProcessingTime(MIN + 3_000);
        summary(h, 1, 0, 0, MIN);                            // a SUMMARY episode: no detailed documents
        summary(h, 1, 1, 0, MIN);
        checkpoint(h, 1);
        assertEquals(1, store.logs("empty").size());
        assertTrue(store.blocked.isEmpty());

        // Episode 2 drained, but episode 4 already wrote into the same index (the seal came late).
        store.add(2, 5);
        store.add(4, 7);
        h.setProcessingTime(3 * MIN + 3_000);
        summary(h, 2, 0, 5, 3 * MIN);
        summary(h, 2, 1, 0, 3 * MIN);
        summary(h, 3, 0, 0, 3 * MIN);
        summary(h, 3, 1, 0, 3 * MIN);
        checkpoint(h, 2);
        assertEquals(1, store.logs("deferred").size());
        assertTrue(store.blocked.isEmpty());

        h.setProcessingTime(7 * MIN + 3_000);
        summary(h, 4, 0, 3, 7 * MIN);
        summary(h, 4, 1, 4, 7 * MIN);
        checkpoint(h, 3);
        Map<String, Object> seal = store.logs("seal").get(0);
        assertEquals(List.of(2, 4), seal.get("episodes"));
        assertEquals(12L, seal.get("storeCount"));
        assertTrue(store.blocked.contains("provenance-detailed-000001"));
        h.close();
    }

    @Test
    void quietIntervalPassedRequeuesToTheNextWindowEnd() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        store.add(2, 4);
        h.setProcessingTime(3 * MIN + 56_000);               // E + 56 s: interval passed
        summary(h, 2, 0, 2, 3 * MIN);
        summary(h, 2, 1, 2, 3 * MIN);
        checkpoint(h, 1);
        assertEquals(1, store.logs("requeue").size());
        assertFalse(store.calls.contains("count"));
        h.setProcessingTime(4 * MIN + 1_000);
        checkpoint(h, 2);                                    // < next E + 2 s
        assertFalse(store.calls.contains("count"));
        h.setProcessingTime(4 * MIN + 2_000);
        checkpoint(h, 3);
        assertTrue(store.blocked.contains("provenance-detailed-000001"));
        h.close();
    }

    @Test
    void shortStoreCountWaitsForTheNextCheckpoint() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        store.add(2, 3);
        h.setProcessingTime(3 * MIN + 2_000);
        summary(h, 2, 0, 2, 3 * MIN);
        summary(h, 2, 1, 2, 3 * MIN);
        checkpoint(h, 1);
        assertEquals(1, store.logs("count-short").size());
        assertTrue(store.blocked.isEmpty());
        store.add(2, 1);
        checkpoint(h, 2);
        assertTrue(store.blocked.contains("provenance-detailed-000001"));
        h.close();
    }

    @Test
    void crashAfterRolloverReplaysWithoutASecondRolloverOrCrash() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", 2);
        h.setup();
        h.open();
        store.add(2, 4);
        h.setProcessingTime(3 * MIN + 2_000);
        summary(h, 2, 0, 2, 3 * MIN);
        summary(h, 2, 1, 2, 3 * MIN);
        OperatorSubtaskState snap = h.snapshot(1, h.getProcessingTime());
        h.notifyOfCompletedCheckpoint(1);
        assertThrows(Exception.class, () -> h.setProcessingTime(h.getProcessingTime() + 1));
        assertTrue(store.calls.contains("rollover provenance-detailed-000001"));
        assertTrue(store.blocked.isEmpty());

        // Restore from the checkpoint that gated the episode: the seal is replayed.
        var r = harness(store, "seal", 2);
        r.setup();
        r.initializeState(snap);
        r.setProcessingTime(3 * MIN + 10_000);
        r.open();
        checkpoint(r, 2);                                    // the first checkpoint after restore gates again
        long rollovers = store.calls.stream().filter(c -> c.startsWith("rollover")).count();
        assertEquals(1, rollovers);
        assertTrue(store.blocked.contains("provenance-detailed-000001"));
        assertTrue(store.merged.contains("provenance-detailed-000001"));
        assertEquals(false, store.logs("seal").get(0).get("rolledOverHere"));
        r.close();
    }

    @Test
    void foreignDocumentOfASealedEpisodeFailsTheTask() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "seal", null);
        h.setup();
        h.open();
        store.add(2, 4);
        h.setProcessingTime(3 * MIN + 2_000);
        summary(h, 2, 0, 2, 3 * MIN);
        summary(h, 2, 1, 2, 3 * MIN);
        checkpoint(h, 1);
        assertTrue(store.blocked.contains("provenance-detailed-000001"));

        store.add(2, 1);                                    // a late document reached the new write index
        store.add(4, 1);
        h.setProcessingTime(5 * MIN + 2_000);
        summary(h, 3, 0, 0, 5 * MIN);
        summary(h, 3, 1, 0, 5 * MIN);
        h.snapshot(2, h.getProcessingTime());
        h.notifyOfCompletedCheckpoint(2);
        assertThrows(Exception.class, () -> h.setProcessingTime(h.getProcessingTime() + 1));
        assertEquals(1, store.logs("assert-fail").size());
    }

    @Test
    void namingModeOnlyCounts() throws Exception {
        FakeStore store = new FakeStore();
        var h = harness(store, "naming", null);
        h.setup();
        h.open();
        store.docs.put("provenance-detailed-ep-2", new TreeMap<>(Map.of(2, 4L)));
        h.setProcessingTime(3 * MIN + 2_000);
        summary(h, 2, 0, 2, 3 * MIN);
        summary(h, 2, 1, 2, 3 * MIN);
        checkpoint(h, 1);
        assertEquals(1, store.logs("count").size());
        assertEquals(4L, store.logs("count").get(0).get("storeCount"));
        assertTrue(store.blocked.isEmpty());
        assertFalse(store.calls.stream().anyMatch(c -> c.startsWith("rollover")));
        h.close();
    }
}
