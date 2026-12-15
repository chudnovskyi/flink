package vessel.functions;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

/**
 * Drives {@link AisCleaner} through Flink's operator test harness: a real keyed operator with real
 * keyed state, but no job, no cluster and no threads. Records are processed one at a time, in the
 * order the test sends them, which makes stateful logic easy to test.
 */
class AisCleanerTest {

  private static final int SHIP_A = 1;
  private static final int SHIP_B = 2;

  @Test
  void passesThroughThePositionsOfAShipThatAreNewerAndValid() throws Exception {
    AisPosition first = position(SHIP_A, "10:00");
    AisPosition second = position(SHIP_A, "10:30");

    assertThat(process(first, second)).containsExactly(first, second);
  }

  @Test
  void dropsAnExactDuplicate() throws Exception {
    AisPosition p = position(SHIP_A, "10:00");

    assertThat(process(p, p)).containsExactly(p);
  }

  @Test
  void dropsAPositionWithTheSameTimestampEvenIfTheCoordinatesDiffer() throws Exception {
    AisPosition first = position(SHIP_A, "10:00", 51.9, 4.4, 5.0);
    AisPosition sameTime = position(SHIP_A, "10:00", 52.0, 4.5, 6.0);

    assertThat(process(first, sameTime)).containsExactly(first);
  }

  @Test
  void dropsAPositionOlderThanTheLastAcceptedOne() throws Exception {
    AisPosition first = position(SHIP_A, "10:00");
    AisPosition newer = position(SHIP_A, "11:00");
    AisPosition late = position(SHIP_A, "10:30");
    AisPosition afterwards = position(SHIP_A, "11:30");

    assertThat(process(first, newer, late, afterwards)).containsExactly(first, newer, afterwards);
  }

  @Test
  void dropsInvalidPositions() throws Exception {
    AisPosition ok = position(SHIP_A, "10:00");
    AisPosition badLat = position(SHIP_A, "10:10", 91.0, 4.4, 5.0);
    AisPosition badLon = position(SHIP_A, "10:20", 51.9, 181.0, 5.0);
    AisPosition badSpeed = position(SHIP_A, "10:30", 51.9, 4.4, 102.0);
    AisPosition notANumber = position(SHIP_A, "10:40", Double.NaN, 4.4, 5.0);
    AisPosition ok2 = position(SHIP_A, "10:50");

    assertThat(process(ok, badLat, badLon, badSpeed, notANumber, ok2)).containsExactly(ok, ok2);
  }

  @Test
  void anInvalidPositionDoesNotAdvanceTheLastAcceptedTime() throws Exception {
    AisPosition ok = position(SHIP_A, "10:00");
    AisPosition invalidButNewest = position(SHIP_A, "12:00", 91.0, 4.4, 5.0);
    AisPosition validBetween = position(SHIP_A, "11:00");

    // 11:00 is older than the invalid 12:00, but 12:00 was never accepted, so 11:00 must pass.
    assertThat(process(ok, invalidButNewest, validBetween)).containsExactly(ok, validBetween);
  }

  @Test
  void aDroppedPositionDoesNotChangeTheLastAcceptedTime() throws Exception {
    AisPosition first = position(SHIP_A, "10:00");
    AisPosition newer = position(SHIP_A, "11:00");
    AisPosition stale = position(SHIP_A, "10:30");
    AisPosition justAfterNewer = position(SHIP_A, "11:00:01");

    assertThat(process(first, newer, stale, justAfterNewer))
        .containsExactly(first, newer, justAfterNewer);
  }

  @Test
  void eachShipHasItsOwnLastAcceptedTime() throws Exception {
    AisPosition aLate = position(SHIP_A, "12:00");
    AisPosition bEarly = position(SHIP_B, "10:00"); // older than ship A's, but ship B's first
    AisPosition bStale = position(SHIP_B, "09:00");
    AisPosition aStale = position(SHIP_A, "11:00");
    AisPosition aNext = position(SHIP_A, "12:30");

    assertThat(process(aLate, bEarly, bStale, aStale, aNext)).containsExactly(aLate, bEarly, aNext);
  }

  @Test
  void keepsTwentySixOfTheThirtySamplePositions() throws Exception {
    List<AisPosition> out = process(SampleData.positions().toArray(AisPosition[]::new));

    assertThat(out).hasSize(26);
    assertThat(timesOf(out, 1001)).hasSize(16);
    assertThat(timesOf(out, 1002)).hasSize(6);
    // Ship 1003 loses the duplicate 00:40, the late 01:10, the invalid lat (02:10) and speed (02:40).
    assertThat(timesOf(out, 1003)).containsExactly("00:10", "00:40", "01:40", "03:10");
  }

  @Test
  void theLastAcceptedTimeIsFlinkStateSoItSurvivesARestore() throws Exception {
    AisPosition first = position(SHIP_A, "10:00");
    AisPosition stale = position(SHIP_A, "09:00");
    AisPosition newer = position(SHIP_A, "11:00");

    OperatorSubtaskState snapshot;
    try (var before = newHarness()) {
      before.open();
      before.processElement(first, millis(first));
      snapshot = before.snapshot(1L, 1L); // what a checkpoint would store
    }

    // A brand-new operator instance, as after a crash: it only knows what the snapshot tells it.
    // A plain Java field or HashMap in the function would be empty here and let `stale` through.
    try (var after = newHarness()) {
      after.initializeState(snapshot);
      after.open();
      after.processElement(stale, millis(stale));
      after.processElement(newer, millis(newer));

      assertThat(after.extractOutputValues()).containsExactly(newer);
    }
  }

  private static List<AisPosition> process(AisPosition... positions) throws Exception {
    try (var harness = newHarness()) {
      harness.open();
      for (AisPosition p : positions) {
        harness.processElement(p, millis(p));
      }
      return harness.extractOutputValues();
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, AisPosition, AisPosition>
      newHarness() throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<>(
        new KeyedProcessOperator<>(new AisCleaner()), AisPosition::shipId, Types.INT);
  }

  private static long millis(AisPosition p) {
    return p.timestamp().toEpochMilli();
  }

  private static List<String> timesOf(List<AisPosition> positions, int shipId) {
    return positions.stream()
        .filter(p -> p.shipId() == shipId)
        .map(p -> p.timestamp().toString().substring(11, 16))
        .toList();
  }

  private static AisPosition position(int shipId, String time) {
    return position(shipId, time, 51.9, 4.4, 5.0);
  }

  private static AisPosition position(
      int shipId, String time, double lat, double lon, double speed) {
    String hhmmss = time.length() == 5 ? time + ":00" : time;
    return new AisPosition(shipId, Instant.parse("2026-12-01T" + hhmmss + "Z"), lat, lon, speed);
  }
}
