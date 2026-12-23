package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.provenance.GraphAwareAccumulator;
import org.romanmoravskyi.phd.usecases.storageprovenance.provenance.GraphAwareProvenanceStrategy;

/**
 * Window accumulator: the anomaly rule and running statistics over {@link EnrichedSensorReading} (the joined
 * tuple), on the graph-aware provenance base. The metadata carried on the enriched reading never affects the
 * statistics or the anomaly flag; only {@code value}/{@code key}/{@code timestamp}/{@code stimulus} do. The result
 * also carries the level and the episode number of the first tuple, and its provenance node the shared-block hash.
 */
@Getter
@Setter
public class SensorReadingAnomalyAccumulator extends GraphAwareAccumulator<EnrichedSensorReading, AnomalyDetectionResult> {

    private static final double BASE_THRESHOLD = 5.0;

    private String key;
    private int count;
    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long stimulus;
    private long maxTimestamp;
    private long minTimestamp;
    private ProvenanceLevel provenanceLevel;
    /** Episode of the window's first tuple. */
    private int episodeSeq;

    public SensorReadingAnomalyAccumulator(GraphAwareProvenanceStrategy strategy) {
        super(strategy);
    }

    @Override
    protected void doAdd(EnrichedSensorReading tuple) {
        if (key == null) {
            key = tuple.getKey();
            count = 1;
            average = tuple.getValue();
            min = tuple.getValue();
            max = tuple.getValue();
            anomalyDetected = false;
            stimulus = tuple.getTimestamp();
            minTimestamp = tuple.getTimestamp();
            maxTimestamp = tuple.getTimestamp();
            provenanceLevel = tuple.getProvenanceLevel();
            episodeSeq = tuple.getEpisodeSeq();
        } else {
            count++;
            average += (tuple.getValue() - average) / count;
            min = Math.min(min, tuple.getValue());
            max = Math.max(max, tuple.getValue());
            stimulus = Math.max(stimulus, tuple.getStimulus());
            maxTimestamp = Math.max(maxTimestamp, tuple.getTimestamp());
        }

        anomalyDetected = isAnomalyDetected(tuple);
    }

    @Override
    protected AnomalyDetectionResult doGetAggregatedResult() {
        return new AnomalyDetectionResult(this);
    }

    private boolean isAnomalyDetected(EnrichedSensorReading value) {
        return Math.abs(value.getValue() - average) > BASE_THRESHOLD;
    }
}
