package vessel.jobs;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

class Task03CleaningJobTest {

  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  void cleansTheSampleDataAtAnyParallelism(int parallelism) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);

    List<AisPosition> out = new ArrayList<>();
    try (CloseableIterator<AisPosition> it =
        Task03CleaningJob.clean(env.fromData(SampleData.positions())).executeAndCollect("task-03")) {
      it.forEachRemaining(out::add);
    }

    assertThat(out).hasSize(26);
    // Order across ships is undefined, but each ship's own records stay in arrival order.
    Map<Integer, List<String>> times =
        out.stream()
            .collect(
                Collectors.groupingBy(
                    AisPosition::shipId,
                    Collectors.mapping(
                        p -> p.timestamp().toString().substring(11, 16), Collectors.toList())));
    assertThat(times.get(1003)).containsExactly("00:10", "00:40", "01:40", "03:10");
    assertThat(times.get(1002)).containsExactly("00:00", "00:30", "01:00", "01:30", "02:00", "02:30");
    assertThat(times.get(1001)).hasSize(16).startsWith("00:00", "00:30").endsWith("08:30", "09:00");
  }
}
