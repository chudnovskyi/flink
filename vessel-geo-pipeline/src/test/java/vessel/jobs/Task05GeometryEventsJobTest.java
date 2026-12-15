package vessel.jobs;

import static org.assertj.core.api.Assertions.assertThat;
import static vessel.domain.EventType.ENTER;
import static vessel.domain.EventType.EXIT;

import java.time.Instant;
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
import vessel.domain.GeometryEvent;
import vessel.domain.ZoneMatch;

class Task05GeometryEventsJobTest {

  private static final String ANCHORAGE = "NLRTM-ANCH";
  private static final String ROTTERDAM = "NLRTM";
  private static final String DOVER = "DOVER";

  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  void producesTheSevenEventsOfTheSampleDataAtAnyParallelism(int parallelism) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    DataStream<AisPosition> cleaned = Task03CleaningJob.clean(env.fromData(SampleData.positions()));
    DataStream<ZoneMatch> matches = Task04ZoneMatchingJob.matchZones(cleaned, SampleData.zones());

    List<GeometryEvent> out = new ArrayList<>();
    try (CloseableIterator<GeometryEvent> it =
        Task05GeometryEventsJob.detect(matches).executeAndCollect("task-05")) {
      it.forEachRemaining(out::add);
    }

    assertThat(out).hasSize(7);
    // Order across ships is undefined, but within a ship the events must be in the order they happened.
    Map<Integer, List<GeometryEvent>> byShip =
        out.stream().collect(Collectors.groupingBy(GeometryEvent::shipId));
    assertThat(byShip.get(1001))
        .containsExactly(
            new GeometryEvent(1001, ANCHORAGE, ENTER, at("00:30")),
            new GeometryEvent(1001, ANCHORAGE, EXIT, at("03:30")),
            new GeometryEvent(1001, ROTTERDAM, ENTER, at("03:30")),
            new GeometryEvent(1001, ROTTERDAM, EXIT, at("09:00")));
    assertThat(byShip.get(1002))
        .containsExactly(
            new GeometryEvent(1002, DOVER, ENTER, at("00:30")),
            new GeometryEvent(1002, DOVER, EXIT, at("02:00")));
    // Ship 1003 goes dark inside the anchorage: no EXIT.
    assertThat(byShip.get(1003))
        .containsExactly(new GeometryEvent(1003, ANCHORAGE, ENTER, at("00:40")));
  }

  private static Instant at(String hhmm) {
    return Instant.parse("2026-12-01T" + hhmm + ":00Z");
  }
}
