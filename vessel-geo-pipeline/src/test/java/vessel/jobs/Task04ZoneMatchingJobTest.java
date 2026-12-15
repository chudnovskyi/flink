package vessel.jobs;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vessel.data.SampleData;
import vessel.domain.AisPosition;
import vessel.domain.ZoneMatch;

class Task04ZoneMatchingJobTest {

  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  // Unlike the harness test, this one really ships the function to the task slots: it fails if the
  // function isn't serializable, or if ZoneMatch can't cross the network between subtasks.
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  void matchesTheCleanedSampleDataAtAnyParallelism(int parallelism) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    DataStream<AisPosition> cleaned = Task03CleaningJob.clean(env.fromData(SampleData.positions()));

    List<ZoneMatch> out = new ArrayList<>();
    try (CloseableIterator<ZoneMatch> it =
        Task04ZoneMatchingJob.matchZones(cleaned, SampleData.zones()).executeAndCollect("task-04")) {
      it.forEachRemaining(out::add);
    }

    assertThat(out).hasSize(26);
    Map<Integer, List<List<String>>> byShip =
        out.stream()
            .collect(
                Collectors.groupingBy(
                    m -> m.position().shipId(),
                    Collectors.mapping(ZoneMatch::zoneIds, Collectors.toList())));
    assertThat(byShip.get(1001)).hasSize(16);
    assertThat(byShip.get(1002))
        .containsExactly(
            List.of(), List.of("DOVER"), List.of("DOVER"), List.of("DOVER"), List.of(), List.of());
    // Ship 1003 survives the cleaner with 4 positions: at sea once, then 3 x in the anchorage.
    assertThat(byShip.get(1003))
        .containsExactly(
            List.of(), List.of("NLRTM-ANCH"), List.of("NLRTM-ANCH"), List.of("NLRTM-ANCH"));
  }
}
