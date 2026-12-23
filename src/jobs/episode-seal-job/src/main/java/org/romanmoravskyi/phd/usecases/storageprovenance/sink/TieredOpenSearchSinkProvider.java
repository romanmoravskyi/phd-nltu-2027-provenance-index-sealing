package org.romanmoravskyi.phd.usecases.storageprovenance.sink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;

/**
 * The tiered provenance sink. Its emitter is deliberately simple: all routing, dedup and document shaping
 * already happened in {@code EpisodeRouterOperator}, so the emitter only translates a pre-shaped
 * {@link StorageDocument} into an {@code IndexRequest}: pick the target alias, set {@code _id} only when the
 * router supplied one, attach the source map. No {@code open()}, no metrics, no state (the
 * {@code Opensearch2Sink} emitter is a serializable lambda and cannot hold any).
 *
 * <p>Uses the same OpenSearch host, port and bulk parameters as the aggregated-results sink.
 */
public class TieredOpenSearchSinkProvider {

    public static Opensearch2Sink<StorageDocument> createTieredProvenanceSink(ParameterTool applicationProperties) {
        return new Opensearch2SinkBuilder<StorageDocument>()
                .setBulkFlushMaxActions(applicationProperties.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(applicationProperties.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(
                        applicationProperties.get("sink.opensearch.hostname"),
                        applicationProperties.getInt("sink.opensearch.port")))
                .setEmitter((document, context, indexer) -> {
                    IndexRequest request = new IndexRequest(document.getTargetAlias());
                    if (document.getDocId() != null) {
                        request.id(document.getDocId());
                    }
                    request.source(document.getSource());
                    indexer.add(request);
                })
                .build();
    }
}
