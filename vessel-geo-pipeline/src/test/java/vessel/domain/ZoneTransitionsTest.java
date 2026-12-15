package vessel.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static vessel.domain.EventType.ENTER;
import static vessel.domain.EventType.EXIT;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Plain JUnit: the transition is a pure function, so no Flink and no state is needed to test every
 * case of "what changed between the previous and the current set of zones".
 */
class ZoneTransitionsTest {

  private static final Instant T = Instant.parse("2026-12-01T10:00:00Z");

  @Test
  void enteringAZoneEmitsEnter() {
    Transition t = ZoneTransitions.transition(List.of(), match(1, "A"));

    assertThat(t.events()).containsExactly(new GeometryEvent(1, "A", ENTER, T));
    assertThat(t.nextState()).containsExactly("A");
  }

  @Test
  void leavingAZoneEmitsExit() {
    Transition t = ZoneTransitions.transition(List.of("A"), match(1));

    assertThat(t.events()).containsExactly(new GeometryEvent(1, "A", EXIT, T));
    assertThat(t.nextState()).isEmpty();
  }

  @Test
  void stayingInsideAZoneEmitsNothing() {
    Transition t = ZoneTransitions.transition(List.of("A"), match(1, "A"));

    assertThat(t.events()).isEmpty();
    assertThat(t.nextState()).containsExactly("A");
  }

  @Test
  void stayingAtSeaEmitsNothing() {
    Transition t = ZoneTransitions.transition(List.of(), match(1));

    assertThat(t.events()).isEmpty();
    assertThat(t.nextState()).isEmpty();
  }

  @Test
  void movingStraightFromOneZoneToAnotherEmitsExitBeforeEnter() {
    Transition t = ZoneTransitions.transition(List.of("A"), match(1, "B"));

    assertThat(t.events())
        .containsExactly(new GeometryEvent(1, "A", EXIT, T), new GeometryEvent(1, "B", ENTER, T));
    assertThat(t.nextState()).containsExactly("B");
  }

  @Test
  void onlyTheZonesThatChangedProduceEvents() {
    Transition t = ZoneTransitions.transition(List.of("A", "B"), match(1, "B", "C"));

    assertThat(t.events())
        .containsExactly(new GeometryEvent(1, "A", EXIT, T), new GeometryEvent(1, "C", ENTER, T));
    assertThat(t.nextState()).containsExactly("B", "C");
  }

  @Test
  void exitsFollowThePreviousOrderAndEntersFollowTheCurrentOrder() {
    Transition leaving = ZoneTransitions.transition(List.of("B", "A"), match(1));
    Transition entering = ZoneTransitions.transition(List.of(), match(1, "B", "A"));

    assertThat(leaving.events())
        .containsExactly(new GeometryEvent(1, "B", EXIT, T), new GeometryEvent(1, "A", EXIT, T));
    assertThat(entering.events())
        .containsExactly(new GeometryEvent(1, "B", ENTER, T), new GeometryEvent(1, "A", ENTER, T));
  }

  @Test
  void aDifferentOrderOfTheSameZonesIsNotAChange() {
    Transition t = ZoneTransitions.transition(List.of("A", "B"), match(1, "B", "A"));

    assertThat(t.events()).isEmpty();
    assertThat(t.nextState()).containsExactly("B", "A");
  }

  @Test
  void eventsCarryTheShipAndTheTimeOfTheCurrentPosition() {
    Instant later = Instant.parse("2026-12-01T11:30:00Z");
    AisPosition position = new AisPosition(1003, later, 51.9, 4.4, 5.0);

    Transition t = ZoneTransitions.transition(List.of(), new ZoneMatch(position, List.of("A")));

    assertThat(t.events()).containsExactly(new GeometryEvent(1003, "A", ENTER, later));
  }

  private static ZoneMatch match(int shipId, String... zoneIds) {
    return new ZoneMatch(new AisPosition(shipId, T, 51.9, 4.4, 5.0), List.of(zoneIds));
  }
}
