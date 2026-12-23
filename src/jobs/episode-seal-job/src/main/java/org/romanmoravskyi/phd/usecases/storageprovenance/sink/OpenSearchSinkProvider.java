package org.romanmoravskyi.phd.usecases.storageprovenance.sink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;

import java.util.HashMap;
import java.util.Map;

/**
 * OpenSearch sink for the aggregated business results. Provenance does not flow through here: the provenance
 * side output goes through {@code EpisodeRouterOperator} (dedup and tier routing) into
 * {@link TieredOpenSearchSinkProvider}.
 */
public class OpenSearchSinkProvider {

    public static Opensearch2Sink<AnomalyDetectionResult> createAnomalyDetectionResultSink(ParameterTool applicationProperties) {
        return new Opensearch2SinkBuilder<AnomalyDetectionResult>()
                .setBulkFlushMaxActions(applicationProperties.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(applicationProperties.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(
                        applicationProperties.get("sink.opensearch.hostname"),
                        applicationProperties.getInt("sink.opensearch.port")))
                .setEmitter((element, context, indexer) -> indexer.add(createAnomalyDetectionResultIndexRequest(element, applicationProperties)))
                .build();
    }

    private static IndexRequest createAnomalyDetectionResultIndexRequest(AnomalyDetectionResult result, ParameterTool applicationProperties) {
        Map<String, Object> jsonMap = new HashMap<>();
        jsonMap.put("sensorId", result.getKey());
        jsonMap.put("alertId", result.getAlertId());
        jsonMap.put("minTimestamp", result.getMinTimestamp());
        jsonMap.put("maxTimestamp", result.getMaxTimestamp());
        jsonMap.put("minValue", result.getMin());
        jsonMap.put("maxValue", result.getMax());
        jsonMap.put("averageValue", result.getAverage());
        jsonMap.put("isAnomalyDetected", result.isAnomalyDetected());

        return new IndexRequest(applicationProperties.get("sink.opensearch.aggregated-readings.index")).source(jsonMap);
    }
}
