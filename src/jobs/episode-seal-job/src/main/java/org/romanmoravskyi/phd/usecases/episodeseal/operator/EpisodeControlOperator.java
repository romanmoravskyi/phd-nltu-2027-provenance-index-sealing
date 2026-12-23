package org.romanmoravskyi.phd.usecases.episodeseal.operator;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Episode control operator: stamps each reading with the capture level and the episode number, and announces
 * every level change downstream. It is a two-input operator wired by
 * {@code connect(control.broadcast()).transform(...)}, because a process function cannot emit a watermark.
 *
 * <p><b>Input 1</b>: enriched readings. Each is stamped with the level in effect, the derived
 * {@link StorageHint} and the episode number {@code episodeSeq}.
 *
 * <p><b>Input 2</b>: the control stream, broadcast to every subtask. The level and the episode number live in
 * broadcast operator state. Before any control message the level is DETAILED and the episode number is 0.
 * Every message whose level differs from the current one increments the number. On a change the operator emits
 * a {@link Watermark} whose value is the new episode number: the drain signal. Flink sends a watermark on every
 * output channel, in order with the records, and the window subtask acts on it only once every input channel has
 * delivered it, so every tuple stamped with a lower number is already in a window at that moment. An idle subtask
 * emits it too, because it processes the broadcast element without data. Every
 * heartbeat (same level) re-emits the current number; Flink drops a watermark that does not advance, and the
 * re-send restores the per-channel watermarks after a restore, which Flink does not checkpoint.
 *
 * <p>Upstream watermarks and watermark statuses are swallowed: the sources emit none that matter, and an IDLE
 * status reaching the window input would let its watermark advance without this channel.
 */
public class EpisodeControlOperator extends AbstractStreamOperator<EnrichedSensorReading>
        implements TwoInputStreamOperator<EnrichedSensorReading, ProvenanceControlMessage, EnrichedSensorReading> {

    private static final Logger LOG = LoggerFactory.getLogger(EpisodeControlOperator.class);

    static final String KEY_SEQ = "episodeSeq";
    static final String KEY_LEVEL = "levelOrdinal";

    public static final MapStateDescriptor<String, Integer> STATE_DESCRIPTOR =
            new MapStateDescriptor<>("episodeControlState", Types.STRING, Types.INT);

    private transient BroadcastState<String, Integer> state;
    private transient int episodeSeq;
    private transient ProvenanceLevel level;

    // Chaining strategy stays HEAD (the AbstractStreamOperator default), the same as Flink's
    // CoBroadcastWithNonKeyedOperator, so this is its own vertex before the shuffle.

    @Override
    public void setup(StreamTask<?, ?> containingTask, StreamConfig config, Output<StreamRecord<EnrichedSensorReading>> output) {
        super.setup(containingTask, config, new NoWatermarkStatusOutput<>(output));
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        state = context.getOperatorStateStore().getBroadcastState(STATE_DESCRIPTOR);
        Integer seq = state.get(KEY_SEQ);
        Integer levelOrdinal = state.get(KEY_LEVEL);
        episodeSeq = seq != null ? seq : 0;
        level = levelOrdinal != null ? ProvenanceLevel.values()[levelOrdinal] : ProvenanceLevel.DETAILED;
        LOG.info("EpisodeControlOperator {}: restored={}, episodeSeq={}, level={}",
                getRuntimeContext().getIndexOfThisSubtask(), context.isRestored(), episodeSeq, level);
    }

    @Override
    public void processElement1(StreamRecord<EnrichedSensorReading> element) throws Exception {
        EnrichedSensorReading value = element.getValue();
        value.setProvenanceLevel(level);
        value.setStorageHint(StorageHint.fromLevel(level));
        value.setEpisodeSeq(episodeSeq);
        output.collect(element);
    }

    @Override
    public void processElement2(StreamRecord<ProvenanceControlMessage> element) throws Exception {
        ProvenanceLevel next = element.getValue().getProvenanceMode();
        if (next != null && next != level) {
            episodeSeq++;
            LOG.info("EpisodeControlOperator {}: level {} -> {}, episodeSeq -> {}",
                    getRuntimeContext().getIndexOfThisSubtask(), level, next, episodeSeq);
            level = next;
            state.put(KEY_SEQ, episodeSeq);
            state.put(KEY_LEVEL, level.ordinal());
        }
        // Drain signal on a change; idempotent re-send on a heartbeat.
        output.emitWatermark(new Watermark(episodeSeq));
    }

    /** Current episode number (tests). */
    int currentEpisodeSeq() {
        return episodeSeq;
    }

    @Override
    public void processWatermark(Watermark mark) {
        // swallowed: the drain signal is this operator's own watermark
    }

    @Override
    public void processWatermark1(Watermark mark) {
        // swallowed
    }

    @Override
    public void processWatermark2(Watermark mark) {
        // swallowed
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus watermarkStatus) {
        // swallowed
    }

    /**
     * Drops watermark statuses. {@code processWatermarkStatus1/2} are final in {@link AbstractStreamOperator}
     * and forward a combined IDLE status downstream, so the filter sits on the output instead.
     */
    static final class NoWatermarkStatusOutput<T> implements Output<StreamRecord<T>> {
        private final Output<StreamRecord<T>> delegate;

        NoWatermarkStatusOutput(Output<StreamRecord<T>> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void emitWatermark(Watermark mark) {
            delegate.emitWatermark(mark);
        }

        @Override
        public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {
            // dropped on purpose
        }

        @Override
        public <X> void collect(OutputTag<X> outputTag, StreamRecord<X> record) {
            delegate.collect(outputTag, record);
        }

        @Override
        public void emitLatencyMarker(LatencyMarker latencyMarker) {
            delegate.emitLatencyMarker(latencyMarker);
        }

        @Override
        public void emitRecordAttributes(RecordAttributes recordAttributes) {
            delegate.emitRecordAttributes(recordAttributes);
        }

        @Override
        public void collect(StreamRecord<T> record) {
            delegate.collect(record);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
