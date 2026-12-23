package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.episodeseal.model.EpisodeSummary;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Hold, count and summary per episode, plus document ids and the naming mode. */
class EpisodeRouterOperatorTest {

    private static final long MIN = 60_000L;

    static ParameterTool params(String mode) {
        return ParameterTool.fromMap(Map.of(
                "run.id", "run1",
                "episode.mode", mode,
                "processing.windows.size.seconds", "60",
                "dedup.enabled", "false"));
    }

    private static OneInputStreamOperatorTestHarness<GraphProvenanceLog, StorageDocument> harness(String mode) throws Exception {
        // subtask 0 of 2
        return new OneInputStreamOperatorTestHarness<>(new EpisodeRouterOperator(params(mode)), 8, 2, 0);
    }

    static GraphProvenanceLog detailed(String sensor, int episode, long windowEnd) {
        GraphProvenanceLog log = new GraphProvenanceLog();
        log.setSensorId(sensor);
        log.setAlertId("a-" + sensor + "-" + windowEnd);
        log.setProvenanceLevel(ProvenanceLevel.DETAILED);
        log.setEpisodeSeq(episode);
        log.setWindowEnd(windowEnd);
        log.setMaxTimestamp(windowEnd - 10);
        log.setMinTimestamp(windowEnd - MIN + 10);
        return log;
    }

    private static List<EpisodeSummary> summaries(OneInputStreamOperatorTestHarness<GraphProvenanceLog, StorageDocument> h) {
        return h.getSideOutput(EpisodeRouterOperator.SUMMARY_TAG).stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    @Test
    void idleSubtaskReleasesWithZeroAtTheEndOfTheOpenWindow() throws Exception {
        var h = harness("seal");
        h.setup();
        h.open();
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(2));     // changes 1 and 2 happened; episodes 0 and 1 ended
        h.setProcessingTime(59_999L);
        assertTrue(h.getSideOutput(EpisodeRouterOperator.SUMMARY_TAG) == null
                || h.getSideOutput(EpisodeRouterOperator.SUMMARY_TAG).isEmpty(), "no release before the window end");
        h.setProcessingTime(MIN);
        List<EpisodeSummary> s = summaries(h);
        assertEquals(2, s.size());
        assertEquals(0, s.get(0).episodeSeq);
        assertEquals(1, s.get(1).episodeSeq);
        for (EpisodeSummary x : s) {
            assertEquals(0L, x.docsEmitted);
            assertEquals(MIN, x.windowEnd);
            assertEquals(0, x.subtask);
            assertEquals(2, x.numSubtasks);
        }
        h.close();
    }

    @Test
    void countsDetailedDocumentsWithDeterministicIds() throws Exception {
        var h = harness("seal");
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processElement(new StreamRecord<>(detailed("s1", 0, MIN)));
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(1));
        // the window that was open at the signal fires at E - 1, before the release at E
        h.setProcessingTime(MIN - 1);
        h.processElement(new StreamRecord<>(detailed("s2", 0, MIN)));
        h.setProcessingTime(MIN);
        List<EpisodeSummary> s = summaries(h);
        assertEquals(1, s.size());
        assertEquals(0, s.get(0).episodeSeq);
        assertEquals(2L, s.get(0).docsEmitted);

        List<StorageDocument> docs = h.extractOutputValues();
        assertEquals(2, docs.size());
        assertEquals("provenance-detailed-write", docs.get(0).getTargetAlias());
        assertEquals("run1-0-s1-60000", docs.get(0).getDocId());
        assertEquals(0, docs.get(0).getSource().get("episodeSeq"));
        h.close();
    }

    @Test
    void namingModeWritesToTheEpisodeIndex() throws Exception {
        var h = harness("naming");
        h.setup();
        h.open();
        h.processElement(new StreamRecord<>(detailed("s1", 4, 4 * MIN)));
        assertEquals("provenance-detailed-ep-4", h.extractOutputValues().get(0).getTargetAlias());
        h.close();
    }

    @Test
    void backlogReleasesInOrder() throws Exception {
        var h = harness("seal");
        h.setup();
        h.open();
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(2));                    // release 0,1 at 60 s
        h.setProcessingTime(58_000L);
        h.processWatermark(new Watermark(3));                    // same window: release 0..2 at 60 s
        h.processElement(new StreamRecord<>(detailed("s1", 1, MIN)));   // queued tuple of episode 1, window ends 60 s
        h.setProcessingTime(MIN);
        assertEquals(List.of(0, 1, 2), summaries(h).stream().map(x -> x.episodeSeq).collect(Collectors.toList()));
        assertEquals(1L, summaries(h).get(1).docsEmitted);

        h.setProcessingTime(70_000L);
        h.processWatermark(new Watermark(5));                    // release 3,4 at 120 s
        h.processElement(new StreamRecord<>(detailed("s1", 3, 2 * MIN)));
        h.processElement(new StreamRecord<>(detailed("s2", 3, 2 * MIN)));
        h.setProcessingTime(2 * MIN);
        List<EpisodeSummary> s = summaries(h);
        assertEquals(List.of(0, 1, 2, 3, 4), s.stream().map(x -> x.episodeSeq).collect(Collectors.toList()));
        assertEquals(2L, s.get(3).docsEmitted);
        assertEquals(2 * MIN, s.get(3).windowEnd);
        h.close();
    }

    @Test
    void documentOfAReleasedEpisodeFailsTheTask() throws Exception {
        var h = harness("seal");
        h.setup();
        h.open();
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(2));
        h.setProcessingTime(MIN);
        assertThrows(IllegalStateException.class, () -> h.processElement(new StreamRecord<>(detailed("s1", 1, 2 * MIN))));
        List<EpisodeSummary> s = summaries(h);
        assertEquals(EpisodeSummary.TYPE_ASSERT_FAIL, s.get(s.size() - 1).type);
    }

    @Test
    void restoreReArmsTheReleaseAtTheWindowOpenAtRestore() throws Exception {
        var h = harness("seal");
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processElement(new StreamRecord<>(detailed("s1", 0, MIN)));
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(1));
        OperatorSubtaskState snapshot = h.snapshot(1L, 30_000L);
        h.close();

        var r = harness("seal");
        r.setup();
        r.initializeState(snapshot);
        r.setProcessingTime(75_000L);                            // restored after the old window end
        r.open();
        r.setProcessingTime(119_999L);
        assertTrue(r.getSideOutput(EpisodeRouterOperator.SUMMARY_TAG) == null
                || r.getSideOutput(EpisodeRouterOperator.SUMMARY_TAG).isEmpty());
        // the re-fired window delivers its documents before the re-armed release
        r.processElement(new StreamRecord<>(detailed("s2", 0, MIN)));
        r.setProcessingTime(2 * MIN);
        List<EpisodeSummary> s = summaries(r);
        assertEquals(1, s.size());
        assertEquals(0, s.get(0).episodeSeq);
        assertEquals(2L, s.get(0).docsEmitted);                // 1 before the checkpoint + 1 after restore
        assertEquals(2 * MIN, s.get(0).windowEnd);
        // the re-sent signal after restore does not create a second release
        r.processWatermark(new Watermark(1));
        r.setProcessingTime(3 * MIN);
        assertEquals(1, summaries(r).size());
        r.close();
    }
}
