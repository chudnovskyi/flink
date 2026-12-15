package vessel.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static vessel.domain.EventType.ENTER;
import static vessel.domain.EventType.EXIT;

import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import vessel.domain.AisPosition;
import vessel.domain.GeometryEvent;
import vessel.domain.ZoneMatch;

/** The transition rules are tested in ZoneTransitionsTest. This tests the Flink wrapper around them. */
class GeometryEventsDetectorTest {

  private static final String ZONE = "A";

  @Test
  void emitsEnterAndExitAsAShipComesAndGoes() throws Exception {
    List<GeometryEvent> out =
        process(
            match(1, "10:00"), match(1, "10:10", ZONE), match(1, "10:20", ZONE), match(1, "10:30"));

    assertThat(out)
        .containsExactly(
            new GeometryEvent(1, ZONE, ENTER, at("10:10")),
            new GeometryEvent(1, ZONE, EXIT, at("10:30")));
  }

  @Test
  void aShipSeenForTheFirstTimeInsideAZoneEnters() throws Exception {
    List<GeometryEvent> out = process(match(1, "10:00", ZONE));

    assertThat(out).containsExactly(new GeometryEvent(1, ZONE, ENTER, at("10:00")));
  }

  @Test
  void eachShipHasItsOwnPreviousZones() throws Exception {
    List<GeometryEvent> out =
        process(
            match(1, "10:00", ZONE), // ship 1 enters
            match(2, "10:05"), // ship 2 at sea must not make ship 1 leave
            match(2, "10:10", ZONE), // ship 2 enters, although ship 1 is already inside
            match(1, "10:20")); // ship 1 leaves; ship 2 stays

    assertThat(out)
        .containsExactly(
            new GeometryEvent(1, ZONE, ENTER, at("10:00")),
            new GeometryEvent(2, ZONE, ENTER, at("10:10")),
            new GeometryEvent(1, ZONE, EXIT, at("10:20")));
  }

  @Test
  void thePreviousZonesAreFlinkStateSoTheySurviveARestore() throws Exception {
    OperatorSubtaskState snapshot;
    try (var before = newHarness()) {
      before.open();
      before.processElement(match(1, "10:00", ZONE), 0);
      snapshot = before.snapshot(1L, 1L);
    }

    // A new operator instance, as after a crash. It must still know the ship is inside zone A.
    try (var after = newHarness()) {
      after.initializeState(snapshot);
      after.open();
      after.processElement(match(1, "10:30"), 0);

      assertThat(after.extractOutputValues())
          .containsExactly(new GeometryEvent(1, ZONE, EXIT, at("10:30")));
    }
  }

  private static List<GeometryEvent> process(ZoneMatch... matches) throws Exception {
    try (var harness = newHarness()) {
      harness.open();
      for (ZoneMatch m : matches) {
        harness.processElement(m, m.position().timestamp().toEpochMilli());
      }
      return harness.extractOutputValues();
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ZoneMatch, GeometryEvent>
      newHarness() throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<Integer, ZoneMatch, GeometryEvent>(
        new KeyedProcessOperator<>(new GeometryEventsDetector()),
        m -> m.position().shipId(),
        Types.INT);
  }

  private static ZoneMatch match(int shipId, String time, String... zoneIds) {
    return new ZoneMatch(
        new AisPosition(shipId, at(time), 51.9, 4.4, 5.0), List.of(zoneIds));
  }

  private static Instant at(String hhmm) {
    return Instant.parse("2026-12-01T" + hhmm + ":00Z");
  }
}
