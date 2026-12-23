package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.provenance.GraphAwareProvenanceStrategy;

/**
 * Window aggregate that wires the graph-aware accumulator and strategy, so the emitted
 * {@link AnomalyDetectionResult} carries a {@code GraphUrdData} at the levels DETAILED and SUMMARY.
 */
public class SensorReadingAnomalyDetectionAggregateFunction
        implements AggregateFunction<EnrichedSensorReading, SensorReadingAnomalyAccumulator, AnomalyDetectionResult> {

    @Override
    public SensorReadingAnomalyAccumulator createAccumulator() {
        return new SensorReadingAnomalyAccumulator(new GraphAwareProvenanceStrategy());
    }

    @Override
    public SensorReadingAnomalyAccumulator add(EnrichedSensorReading tuple, SensorReadingAnomalyAccumulator accumulator) {
        accumulator.add(tuple);
        return accumulator;
    }

    @Override
    public AnomalyDetectionResult getResult(SensorReadingAnomalyAccumulator accumulator) {
        return accumulator.getAggregatedResult();
    }

    @Override
    public SensorReadingAnomalyAccumulator merge(SensorReadingAnomalyAccumulator a, SensorReadingAnomalyAccumulator b) {
        throw new UnsupportedOperationException("merge");
    }
}
