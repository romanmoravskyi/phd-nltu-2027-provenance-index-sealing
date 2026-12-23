package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.avro.AvroSerializationSchema;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;

import java.nio.charset.StandardCharsets;

public class SinkProvider {

    public static KafkaSink<AnomalyAlert> getAnomalyAlertKafkaSink(ParameterTool parameters) {
        return KafkaSink.<AnomalyAlert>builder()
                .setBootstrapServers(parameters.get("sink.bootstrap.servers"))
                .setProperty("transaction.timeout.ms", "1000")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(parameters.get("sink.topic"))
                        .setKeySerializationSchema((AnomalyAlert element) -> element.getSensorId().getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(AvroSerializationSchema.forSpecific(AnomalyAlert.class))
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
