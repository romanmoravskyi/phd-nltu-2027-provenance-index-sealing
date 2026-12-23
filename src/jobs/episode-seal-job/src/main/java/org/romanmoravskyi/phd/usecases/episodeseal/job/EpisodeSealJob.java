package org.romanmoravskyi.phd.usecases.episodeseal.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.romanmoravskyi.phd.Job;
import org.romanmoravskyi.phd.common.helpers.SinkProvider;
import org.romanmoravskyi.phd.common.helpers.SourceProvider;
import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SensorReadingRawDataMapFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.episodeseal.EpisodeMode;
import org.romanmoravskyi.phd.usecases.episodeseal.operator.EpisodeControlOperator;
import org.romanmoravskyi.phd.usecases.episodeseal.operator.EpisodeRouterOperator;
import org.romanmoravskyi.phd.usecases.episodeseal.operator.EpisodeSealer;
import org.romanmoravskyi.phd.usecases.episodeseal.store.HttpEpisodeStore;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.AnomalyDetectionResultProcessFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorMetadataMapFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorReadingAnomalyDetectionAggregateFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorReadingMetadataJoinFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.StorageLifecycleCoordinator;
import org.romanmoravskyi.phd.usecases.storageprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.LocationBlock;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.storageprovenance.sink.OpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.storageprovenance.sink.TieredOpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.ScheduledControlSource;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.SensorMetadataSourceFactory;

import java.time.Duration;

/**
 * The episode sealing job: it closes a detailed-provenance index only after the detailed-capture episode that
 * wrote it has ended and all its documents are stored.
 *
 * <pre>
 * readings Kafka ─► map ─┐ keyBy(sensorId)
 *                        ├─► join ─► episode-control-operator ─► keyBy(sensorId) ─► 60 s processing-time window
 * metadata Kafka ─► map ─┘              ▲ (broadcast)                              ─► process ─┬─► aggregated results, alerts
 *            scheduled control source ──┤ (par. 1)                                             └─► episode-router ─► tiered sink
 *                                       └─► storage-lifecycle-coordinator (refresh relax only)       │ summaries
 *                                                                                                     ▼
 *                                                                                    episode-sealer (par. 1)
 * </pre>
 *
 * <p>Window, process function, router and tiered-sink writer form one chain (the router is
 * {@code ChainingStrategy.ALWAYS}). The run script checks the plan of the submitted job for it before it starts
 * the load. Only {@code control.source.type=scheduled} is accepted: capture levels follow a fixed schedule.
 */
public record EpisodeSealJob(String jobName) implements Job {

    private static final org.slf4j.Logger LOGGER = org.slf4j.LoggerFactory.getLogger(EpisodeSealJob.class);

    public void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception {
        executionEnvironment.getConfig().registerKryoType(GraphUrdData.class);
        executionEnvironment.getConfig().registerKryoType(ProvenanceGraphMeta.class);
        executionEnvironment.getConfig().registerKryoType(EnrichedSensorReading.class);
        executionEnvironment.getConfig().registerKryoType(GraphProvenanceLog.class);
        executionEnvironment.getConfig().registerKryoType(JoinedMetadata.class);
        executionEnvironment.getConfig().registerKryoType(SensorMetadata.class);
        executionEnvironment.getConfig().registerKryoType(LocationBlock.class);
        executionEnvironment.getConfig().registerKryoType(StorageDocument.class);

        // Fail fast at submission on a missing or unknown mode.
        EpisodeMode mode = EpisodeMode.parse(parameters.get("episode.mode"));
        String controlType = parameters.get("control.source.type", "scheduled");
        if (!"scheduled".equals(controlType)) {
            throw new IllegalArgumentException("control.source.type '" + controlType + "': the episode-seal build accepts only 'scheduled'");
        }

        KafkaSource<SensorReadingRawData> readingsSource = SourceProvider.getSensorReadingRawDataKafkaSource(parameters);
        SingleOutputStreamOperator<SensorReading> readingStream = executionEnvironment
                .fromSource(readingsSource, WatermarkStrategy.noWatermarks(), "readings-kafka-source")
                .uid("readings-kafka-source")
                .name("readings-kafka-source")
                .map(new SensorReadingRawDataMapFunction())
                .uid("sensor-reading-map-function")
                .name("sensor-reading-map-function");

        KafkaSource<SensorMetadata> metadataSource = SensorMetadataSourceFactory.create(parameters);
        SingleOutputStreamOperator<SensorMetadata> metadataStream = executionEnvironment
                .fromSource(metadataSource, WatermarkStrategy.noWatermarks(), "metadata-kafka-source")
                .uid("metadata-kafka-source")
                .name("metadata-kafka-source")
                .map(new SensorMetadataMapFunction())
                .uid("sensor-metadata-map-function")
                .name("sensor-metadata-map-function");

        SingleOutputStreamOperator<EnrichedSensorReading> enrichedStream = readingStream
                .keyBy(SensorReading::getKey)
                .connect(metadataStream.keyBy(SensorMetadata::getSensorId))
                .process(new SensorReadingMetadataJoinFunction())
                .uid("sensor-reading-metadata-join-function")
                .name("sensor-reading-metadata-join-function");

        DataStream<ProvenanceControlMessage> controlStream = executionEnvironment
                .fromSource(new ScheduledControlSource(parameters), WatermarkStrategy.noWatermarks(), "provenance-control-source")
                .returns(Types.POJO(ProvenanceControlMessage.class))
                .setParallelism(1)
                .uid("provenance-control-source")
                .name("provenance-control-source");

        // The coordinator only relaxes the refresh interval, on a promote and after a rollover while the level is
        // DETAILED; closing the index is the sealer's task.
        controlStream
                .process(new StorageLifecycleCoordinator(parameters))
                .returns(Types.VOID)
                .setParallelism(1)
                .uid("storage-lifecycle-coordinator")
                .name("storage-lifecycle-coordinator")
                .addSink(new DiscardingSink<>())
                .setParallelism(1)
                .uid("storage-lifecycle-coordinator-sink")
                .name("storage-lifecycle-coordinator-sink");

        // Stamps level and episode number on each reading and sends the drain signal as a watermark.
        SingleOutputStreamOperator<EnrichedSensorReading> stampedStream = enrichedStream
                .connect(controlStream.broadcast())
                .transform("episode-control-operator", TypeInformation.of(EnrichedSensorReading.class),
                        new EpisodeControlOperator())
                .uid("episode-control-operator")
                .name("episode-control-operator");

        SingleOutputStreamOperator<AnomalyDetectionResult> anomalyResultsDataStream = stampedStream
                .keyBy(new EnrichedSensorReadingKeySelector())
                .window(TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(parameters.getInt("processing.windows.size.seconds"))))
                .aggregate(new SensorReadingAnomalyDetectionAggregateFunction())
                .uid("sensor-reading-anomaly-process-window-function")
                .name("sensor-reading-anomaly-process-window-function")
                .process(new AnomalyDetectionResultProcessFunction())
                .uid("anomaly-detection-result-process-function")
                .name("anomaly-detection-result-process-function");

        // Router: holds each ended episode until its windows have fired, then emits a summary. Chained to the
        // window; the tiered sink writer chains to it.
        SingleOutputStreamOperator<StorageDocument> routed = anomalyResultsDataStream
                .getSideOutput(OutputTags.DETAILED_PROVENANCE)
                .transform("episode-router", TypeInformation.of(StorageDocument.class), new EpisodeRouterOperator(parameters))
                .uid("episode-router")
                .name("episode-router");

        routed
                .sinkTo(TieredOpenSearchSinkProvider.createTieredProvenanceSink(parameters))
                .uid("tiered-provenance-opensearch-sink")
                .name("tiered-provenance-opensearch-sink");

        // The sealing step, parallelism 1.
        routed
                .getSideOutput(EpisodeRouterOperator.SUMMARY_TAG)
                .transform("episode-sealer", Types.VOID, new EpisodeSealer(parameters, new HttpEpisodeStore(parameters)))
                .setParallelism(1)
                .setMaxParallelism(1)
                .uid("episode-sealer")
                .name("episode-sealer")
                .addSink(new DiscardingSink<>())
                .setParallelism(1)
                .uid("episode-sealer-sink")
                .name("episode-sealer-sink");

        anomalyResultsDataStream
                .getSideOutput(OutputTags.ANOMALY_ALERT)
                .sinkTo(SinkProvider.getAnomalyAlertKafkaSink(parameters))
                .uid("anomaly-alert-kafka-sink")
                .name("anomaly-alert-kafka-sink");

        anomalyResultsDataStream
                .sinkTo(OpenSearchSinkProvider.createAnomalyDetectionResultSink(parameters))
                .uid("aggregated-results-opensearch-sink")
                .name("aggregated-results-opensearch-sink");

        LOGGER.info("episode.mode={}", mode);
        executionEnvironment.execute(jobName);
    }

    /** A named class on purpose: a method reference here breaks lambda deserialization. */
    private static final class EnrichedSensorReadingKeySelector implements KeySelector<EnrichedSensorReading, String> {
        @Override
        public String getKey(EnrichedSensorReading value) {
            return value.getKey();
        }
    }
}
