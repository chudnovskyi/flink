package vessel.jobs;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

class Task01FirstJobTest {

  // One embedded Flink cluster shared by all tests of this class. Inside a test,
  // getExecutionEnvironment() returns an environment that submits jobs to it.
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(2)
              .build());

  @Test
  void describesOnlyPositionsFasterThanFiveKnots() throws Exception {
    List<String> result = run(SampleData.positions(), 2);

    // Any order: with parallelism 2, the two subtasks interleave their output.
    assertThat(result)
        .containsExactlyInAnyOrder(
            "1001 2026-12-01T00:00:00Z 12.0 kn",
            "1001 2026-12-01T00:30:00Z 8.0 kn",
            "1001 2026-12-01T03:00:00Z 6.0 kn",
            "1001 2026-12-01T03:30:00Z 7.0 kn",
            "1001 2026-12-01T08:30:00Z 9.0 kn",
            "1001 2026-12-01T09:00:00Z 13.0 kn",
            "1002 2026-12-01T00:00:00Z 14.0 kn",
            "1002 2026-12-01T00:30:00Z 14.5 kn",
            "1002 2026-12-01T01:00:00Z 14.2 kn",
            "1002 2026-12-01T01:30:00Z 13.9 kn",
            "1002 2026-12-01T02:00:00Z 14.1 kn",
            "1002 2026-12-01T02:30:00Z 14.0 kn",
            "1003 2026-12-01T00:10:00Z 10.0 kn",
            "1003 2026-12-01T00:40:00Z 7.0 kn",
            "1003 2026-12-01T00:40:00Z 7.0 kn",
            "1003 2026-12-01T02:40:00Z 102.0 kn");
  }

  @Test
  void excludesExactlyFiveKnots() throws Exception {
    Instant t = Instant.parse("2026-12-01T10:00:00Z");
    List<AisPosition> input =
        List.of(
            new AisPosition(1, t, 51.9, 4.4, 5.0),
            new AisPosition(2, t, 51.9, 4.4, 5.1),
            new AisPosition(3, t, 51.9, 4.4, 4.9));

    assertThat(run(input, 1)).containsExactly("2 2026-12-01T10:00:00Z 5.1 kn");
  }

  @Test
  void slowOnlyInputGivesNoOutput() throws Exception {
    Instant t = Instant.parse("2026-12-01T10:00:00Z");
    List<AisPosition> slowOnly = List.of(new AisPosition(1, t, 51.9, 4.4, 0.0));

    assertThat(run(slowOnly, 1)).isEmpty();
  }

  @Test
  void parallelismOneKeepsSourceOrder() throws Exception {
    List<String> result = run(SampleData.positions(), 1);

    // One subtask per operator, connected one-to-one: nothing can overtake anything.
    assertThat(result).hasSize(16);
    assertThat(result.get(0)).isEqualTo("1001 2026-12-01T00:00:00Z 12.0 kn");
    assertThat(result.get(15)).isEqualTo("1001 2026-12-01T09:00:00Z 13.0 kn");
  }

  // executeAndCollect() submits the graph built so far and streams its output back to the test,
  // instead of a sink. It ends when the bounded source is exhausted.
  private static List<String> run(List<AisPosition> input, int parallelism) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    DataStream<String> out = Task01FirstJob.describeFastPositions(env.fromData(input));

    List<String> result = new ArrayList<>();
    try (CloseableIterator<String> it = out.executeAndCollect("task-01-test")) {
      it.forEachRemaining(result::add);
    }
    return result;
  }
}
