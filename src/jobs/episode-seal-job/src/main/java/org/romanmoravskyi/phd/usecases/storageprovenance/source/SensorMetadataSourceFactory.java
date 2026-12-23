package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

/**
 * Kafka source for the sensor-metadata dimension stream (Avro).
 *
 * <p>Consumed from the earliest offsets on purpose: the initial dump of the dimension must be picked up even if the
 * job starts after the producer, so every sensor's metadata (and its shared location block) is seen. Brokers
 * are reused from {@code source.bootstrap.servers}; topic and group come from the
 * {@code source.metadata.topic} / {@code source.metadata.group} keys.
 */
public class SensorMetadataSourceFactory {

    public static KafkaSource<SensorMetadata> create(ParameterTool parameters) {
        return KafkaSource.<SensorMetadata>builder()
                .setBootstrapServers(parameters.get("source.bootstrap.servers"))
                .setTopics(parameters.get("source.metadata.topic"))
                .setGroupId(parameters.get("source.metadata.group"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(AvroDeserializationSchema.forSpecific(SensorMetadata.class))
                .build();
    }
}
