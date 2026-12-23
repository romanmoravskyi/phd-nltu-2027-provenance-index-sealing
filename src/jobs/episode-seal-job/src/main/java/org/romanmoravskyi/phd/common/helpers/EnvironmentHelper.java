package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.time.Duration;

public class EnvironmentHelper {

    public static ParameterTool loadConfig(StreamExecutionEnvironment env, String[] args) throws IOException {
        if (env instanceof LocalStreamEnvironment) {
            return ParameterTool.fromPropertiesFile("src/main/resources/config.properties");
        } else {
            return ParameterTool.fromArgs(args);
        }
    }

    /**
     * Checkpointing: exactly-once, unaligned with a zero aligned timeout, 600 s checkpoint timeout.
     * Interval and minimum pause come from parameters ({@code checkpoint.interval.ms}, default 5000;
     * {@code checkpoint.min-pause.ms}, default 2000). {@code checkpoint.dir}, when set, overrides the cluster's
     * {@code state.checkpoints.dir}.
     */
    public static void configureCheckpointing(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) {
        long interval = parameters.getLong("checkpoint.interval.ms", 5000L);
        long minPause = parameters.getLong("checkpoint.min-pause.ms", 2000L);
        executionEnvironment.enableCheckpointing(interval, CheckpointingMode.EXACTLY_ONCE);
        executionEnvironment.getCheckpointConfig().setCheckpointTimeout(600000);
        executionEnvironment.getCheckpointConfig().setMinPauseBetweenCheckpoints(minPause);
        executionEnvironment.getCheckpointConfig().enableUnalignedCheckpoints();
        executionEnvironment.getCheckpointConfig().setAlignedCheckpointTimeout(Duration.ZERO);
        String dir = parameters.get("checkpoint.dir", null);
        if (dir != null && !dir.isBlank()) {
            executionEnvironment.getCheckpointConfig().setCheckpointStorage(dir);
        }
    }
}
