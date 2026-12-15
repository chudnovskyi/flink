package vessel.jobs;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class LocalEnvironments {

  private LocalEnvironments() {}

  /**
   * An embedded MiniCluster with the Flink Web UI on http://localhost:8081. Open it while a job
   * runs to see the job graph, operator chaining, parallelism and, later, checkpoints.
   */
  public static StreamExecutionEnvironment withWebUi(int parallelism) {
    Configuration conf = new Configuration();
    conf.set(RestOptions.PORT, 8081);
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
    env.setParallelism(parallelism);
    return env;
  }
}
