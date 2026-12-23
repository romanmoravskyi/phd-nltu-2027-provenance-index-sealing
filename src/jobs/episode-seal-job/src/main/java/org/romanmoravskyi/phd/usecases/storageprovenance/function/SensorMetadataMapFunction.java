package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.common.functions.MapFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

/**
 * Metadata-branch map. Intentionally trivial: the join consumes the raw Avro {@code SensorMetadata} directly
 * (it needs the record to compute the canonical content hashes), so no adaptation is required. It gives the
 * metadata branch a stable, named operator (chained to the source) and a place for any future normalization.
 */
public class SensorMetadataMapFunction implements MapFunction<SensorMetadata, SensorMetadata> {

    @Override
    public SensorMetadata map(SensorMetadata value) {
        return value;
    }
}
