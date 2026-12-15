package vessel.jobs;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

class Task02PerVesselJobTest {

  // 4 slots: the biggest parallelism used below. A job needs as many slots as its widest operator.
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  @Test
  void emitsOneRecordForEveryInputRecord() throws Exception {
    // reduce on an endless stream can't wait for "the end" of a key, so it emits on every update
    // (a "rolling" aggregation). The sample data has 30 positions, so there are 30 outputs, not 3.
    assertThat(run(SampleData.positions(), 2, false)).hasSize(30);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 4})
  void emitsTheRunningMaxSpeedOfEachShipInArrivalOrder(int parallelism) throws Exception {
    List<AisPosition> out = run(SampleData.positions(), parallelism, false);

    // Across ships the order is not defined (the ships are processed by different subtasks), but
    // within one ship it is: all records of a key take the same path through the job.
    Map<Integer, List<AisPosition>> byShip =
        out.stream().collect(Collectors.groupingBy(AisPosition::shipId));

    assertThat(byShip.keySet()).containsExactlyInAnyOrder(1001, 1002, 1003);
    assertThat(speeds(byShip.get(1001))).isEqualTo(concat(repeat(12.0, 15), List.of(13.0)));
    assertThat(speeds(byShip.get(1002))).isEqualTo(concat(List.of(14.0), repeat(14.5, 5)));
    // The invalid 102 kn message wins: reduce knows nothing about validity. Task 3 fixes that.
    assertThat(speeds(byShip.get(1003))).isEqualTo(concat(repeat(10.0, 6), repeat(102.0, 2)));
  }

  @Test
  void keepsTheWholeWinningPositionNotJustItsSpeed() throws Exception {
    List<AisPosition> out = run(SampleData.positions(), 2, false);

    Map<Integer, List<AisPosition>> byShip =
        out.stream().collect(Collectors.groupingBy(AisPosition::shipId));
    List<AisPosition> ship1001 = byShip.get(1001);
    List<AisPosition> ship1002 = byShip.get(1002);

    assertThat(ship1001.get(0).timestamp()).isEqualTo(at("00:00"));
    assertThat(ship1001.get(14).timestamp()).isEqualTo(at("00:00"));
    assertThat(ship1001.get(15).timestamp()).isEqualTo(at("09:00"));
    assertThat(ship1001.get(15).lat()).isEqualTo(52.15);
    assertThat(ship1002.get(5).timestamp()).isEqualTo(at("00:30"));
  }

  @Test
  void aShipNeverSeesAnotherShipsRecords() throws Exception {
    Instant t = at("10:00");
    List<AisPosition> input =
        List.of(
            new AisPosition(1, t, 51.9, 4.4, 50.0),
            new AisPosition(2, t.plusSeconds(60), 51.9, 4.4, 3.0),
            new AisPosition(2, t.plusSeconds(120), 51.9, 4.4, 4.0));

    List<AisPosition> out = run(input, 2, false);

    Map<Integer, List<AisPosition>> byShip =
        out.stream().collect(Collectors.groupingBy(AisPosition::shipId));
    assertThat(speeds(byShip.get(1))).containsExactly(50.0);
    assertThat(speeds(byShip.get(2))).containsExactly(3.0, 4.0);
  }

  @Test
  void theFirstRecordOfAShipPassesThroughUnchanged() throws Exception {
    AisPosition only = new AisPosition(7, at("10:00"), 51.9, 4.4, 9.5);

    assertThat(run(List.of(only), 1, false)).containsExactly(only);
  }

  @Test
  void worksWithGenericTypesDisabled() throws Exception {
    // With generic types disabled, Flink throws instead of silently falling back to Kryo for a type
    // it can't analyse. Your pipeline must stay on Flink's own serializers.
    assertThat(run(SampleData.positions(), 2, true)).hasSize(30);
  }

  @Test
  void aisPositionIsAnalysedAsAPojo() {
    // Records are supported as POJOs, and Instant has a built-in serializer. That's why the test
    // above passes. Add a field of a type Flink can't analyse (for example Optional<Instant>) and
    // see what TypeInformation.of returns then.
    assertThat(TypeInformation.of(AisPosition.class)).isInstanceOf(PojoTypeInfo.class);
  }

  private static List<AisPosition> run(
      List<AisPosition> input, int parallelism, boolean disableGenericTypes) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    if (disableGenericTypes) {
      env.getConfig().disableGenericTypes();
    }
    DataStream<AisPosition> out = Task02PerVesselJob.maxSpeedSoFar(env.fromData(input));

    List<AisPosition> result = new ArrayList<>();
    try (CloseableIterator<AisPosition> it = out.executeAndCollect("task-02-test")) {
      it.forEachRemaining(result::add);
    }
    return result;
  }

  private static List<Double> speeds(List<AisPosition> positions) {
    return positions.stream().map(AisPosition::speedKnots).toList();
  }

  private static List<Double> repeat(double value, int times) {
    return Collections.nCopies(times, value);
  }

  private static List<Double> concat(List<Double> a, List<Double> b) {
    return Stream.concat(a.stream(), b.stream()).toList();
  }

  private static Instant at(String hhmm) {
    return Instant.parse("2026-12-01T" + hhmm + ":00Z");
  }
}
