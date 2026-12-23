package org.romanmoravskyi.phd;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.common.helpers.EnvironmentHelper;
import org.romanmoravskyi.phd.usecases.episodeseal.job.EpisodeSealJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public class JobRunner {
    private static final Logger logger = LoggerFactory.getLogger(JobRunner.class);

    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment executionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment();
        ParameterTool parameters = EnvironmentHelper.loadConfig(executionEnvironment, args);

        EnvironmentHelper.configureCheckpointing(executionEnvironment, parameters);

        if (executionEnvironment instanceof LocalStreamEnvironment) {
            executionEnvironment.setParallelism(8);
        }

        final String runId = parameters.get("run.id", RUN_ID_FMT.format(Instant.now()));
        // The router builds detailed document ids from run.id, so the generated default is pinned here.
        parameters = parameters.mergeWith(ParameterTool.fromMap(java.util.Map.of("run.id", runId)));

        final String jobType = parameters.getRequired("job.type");
        final String jobName = String.format("URD-%s-%s", jobType, runId);

        final Job job = getJob(jobType, jobName);

        job.run(executionEnvironment, parameters);
    }

    /** This jar accepts one job type. */
    private static Job getJob(String jobType, String jobName) {
        logger.info("Job type: {}, job name: {}", jobType, jobName);

        return switch (jobType) {
            case "episode-seal" -> new EpisodeSealJob(jobName);
            default -> throw new IllegalArgumentException("Unknown job type: " + jobType + " (expected: episode-seal)");
        };
    }
}
