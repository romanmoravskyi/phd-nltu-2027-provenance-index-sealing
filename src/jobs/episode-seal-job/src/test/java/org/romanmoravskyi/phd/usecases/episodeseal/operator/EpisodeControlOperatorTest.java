package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The drain signal: episode numbering and the watermark sent on a level change. */
class EpisodeControlOperatorTest {

    private static TwoInputStreamOperatorTestHarness<EnrichedSensorReading, ProvenanceControlMessage, EnrichedSensorReading> harness()
            throws Exception {
        return new TwoInputStreamOperatorTestHarness<>(new EpisodeControlOperator(), 8, 2, 0);
    }

    private static EnrichedSensorReading reading(String sensor) {
        return new EnrichedSensorReading(sensor, 1L, 1L, 1.0, null);
    }

    private static ProvenanceControlMessage control(ProvenanceLevel level) {
        return new ProvenanceControlMessage(level);
    }

    @Test
    void stampsAndSignalsOnEveryLevelChangeOnly() throws Exception {
        var h = harness();
        h.setup();
        h.open();

        h.processElement1(new StreamRecord<>(reading("s1")));          // before any control: DETAILED, episode 0
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.SUMMARY)));   // change -> 1
        h.processElement1(new StreamRecord<>(reading("s2")));
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.SUMMARY)));   // heartbeat
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.DETAILED)));  // change -> 2
        h.processElement1(new StreamRecord<>(reading("s3")));

        List<Object> out = new ArrayList<>(h.getOutput());
        assertEquals(6, out.size());
        EnrichedSensorReading r1 = recordValue(out.get(0));
        assertEquals(0, r1.getEpisodeSeq());
        assertEquals(ProvenanceLevel.DETAILED, r1.getProvenanceLevel());
        assertEquals(new Watermark(1), out.get(1));
        EnrichedSensorReading r2 = recordValue(out.get(2));
        assertEquals(1, r2.getEpisodeSeq());
        assertEquals(ProvenanceLevel.SUMMARY, r2.getProvenanceLevel());
        assertEquals(new Watermark(1), out.get(3));   // heartbeat re-sends the current number, no increment
        assertEquals(new Watermark(2), out.get(4));
        EnrichedSensorReading r3 = recordValue(out.get(5));
        assertEquals(2, r3.getEpisodeSeq());
        assertEquals(ProvenanceLevel.DETAILED, r3.getProvenanceLevel());
        h.close();
    }

    @Test
    void idleSubtaskStillSignals() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        // No data at all on this subtask: the broadcast element alone produces the drain signal.
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.SUMMARY)));
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.NONE)));
        List<Object> out = new ArrayList<>(h.getOutput());
        assertEquals(List.of(new Watermark(1), new Watermark(2)), out);
        h.close();
    }

    @Test
    void upstreamWatermarksAndIdleStatusAreSwallowed() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processWatermark1(new Watermark(1000));
        h.processWatermark2(new Watermark(1000));
        h.processWatermarkStatus1(WatermarkStatus.IDLE);
        h.processWatermarkStatus2(WatermarkStatus.IDLE);
        assertTrue(h.getOutput().isEmpty(), "nothing but the operator's own signal may leave it: " + h.getOutput());
        h.close();
    }

    @Test
    void restoreKeepsTheEpisodeNumberAndHeartbeatResendsIt() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.SUMMARY)));
        h.processElement2(new StreamRecord<>(control(ProvenanceLevel.DETAILED)));
        OperatorSubtaskState snapshot = h.snapshot(1L, 1L);
        h.close();

        var r = harness();
        r.setup();
        r.initializeState(snapshot);
        r.open();
        r.processElement2(new StreamRecord<>(control(ProvenanceLevel.DETAILED)));  // the source's first heartbeat after restore
        r.processElement1(new StreamRecord<>(reading("s1")));
        List<Object> out = new ArrayList<>(r.getOutput());
        assertEquals(new Watermark(2), out.get(0));
        EnrichedSensorReading v = recordValue(out.get(1));
        assertEquals(2, v.getEpisodeSeq());
        assertEquals(ProvenanceLevel.DETAILED, v.getProvenanceLevel());
        r.close();
    }

    @SuppressWarnings("unchecked")
    private static EnrichedSensorReading recordValue(Object o) {
        assertInstanceOf(StreamRecord.class, o);
        return ((StreamRecord<EnrichedSensorReading>) o).getValue();
    }
}
