package org.romanmoravskyi.phd;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public interface Job {
    void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception;
}
