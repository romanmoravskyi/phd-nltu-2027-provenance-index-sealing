package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;

public class SourceProvider {

    public static KafkaSource<SensorReadingRawData> getSensorReadingRawDataKafkaSource(ParameterTool parameters) {
        return KafkaSource.<SensorReadingRawData>builder()
                .setBootstrapServers(parameters.get("source.bootstrap.servers"))
                .setTopics(parameters.get("source.topic"))
                .setGroupId(parameters.get("source.group"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(AvroDeserializationSchema.forSpecific(SensorReadingRawData.class))
                .build();
    }
}
