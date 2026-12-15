package vessel.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;
import vessel.data.SampleData;
import vessel.domain.AisPosition;
import vessel.domain.Zone;
import vessel.domain.ZoneMatch;
import vessel.domain.ZoneType;

/**
 * {@link OneInputStreamOperatorTestHarness} is the harness for operators without keys: same idea as
 * the keyed one in Task 3, but there's no key selector and no keyed state.
 */
class ZoneMatcherTest {

  private static final Instant T = Instant.parse("2026-12-01T10:00:00Z");
  private static final String ROTTERDAM = "NLRTM";
  private static final String ANCHORAGE = "NLRTM-ANCH";
  private static final String DOVER = "DOVER";

  @Test
  void reportsTheZoneThePositionIsInside() throws Exception {
    AisPosition inPort = position(1, 51.90, 4.40);

    List<ZoneMatch> out = match(SampleData.zones(), inPort);

    assertThat(out).containsExactly(new ZoneMatch(inPort, List.of(ROTTERDAM)));
  }

  @Test
  void stillEmitsAMatchWithNoZonesWhenThePositionIsOutsideAllOfThem() throws Exception {
    // Task 5 detects "left the zone" from an empty match, so silence would hide EXIT events.
    AisPosition atSea = position(1, 52.20, 3.40);

    List<ZoneMatch> out = match(SampleData.zones(), atSea);

    assertThat(out).containsExactly(new ZoneMatch(atSea, List.of()));
  }

  @Test
  void aZoneBoundaryBelongsToTheZone() throws Exception {
    AisPosition onTheCorner = position(1, 51.85, 3.95); // Rotterdam's minLat and minLon

    assertThat(match(SampleData.zones(), onTheCorner).get(0).zoneIds()).containsExactly(ROTTERDAM);
  }

  @Test
  void reportsEveryOverlappingZoneInTheOrderTheZonesWereGiven() throws Exception {
    Zone a = new Zone("A", "A", ZoneType.PORT, 0, 10, 0, 10);
    Zone b = new Zone("B", "B", ZoneType.ANCHORAGE, 5, 15, 5, 15);
    AisPosition inBoth = position(1, 7, 7);

    assertThat(match(List.of(a, b), inBoth).get(0).zoneIds()).containsExactly("A", "B");
    assertThat(match(List.of(b, a), inBoth).get(0).zoneIds()).containsExactly("B", "A");
  }

  @Test
  void matchesEveryPositionOfShipsOneThousandOneAndOneThousandTwoOfTheSampleData() throws Exception {
    List<AisPosition> sample = SampleData.positions();

    List<ZoneMatch> out = match(SampleData.zones(), sample.toArray(AisPosition[]::new));

    // 1001: sea, 6 x anchorage, 8 x port (03:30 to 08:30), sea again.
    List<List<String>> expected1001 = new ArrayList<>();
    expected1001.add(List.of());
    repeat(expected1001, 6, ANCHORAGE);
    repeat(expected1001, 8, ROTTERDAM);
    expected1001.add(List.of());
    assertThat(zoneIdsOf(out, 1001)).isEqualTo(expected1001);

    // 1002: sea, 3 x Dover Strait (00:30 to 01:30), then sea again.
    assertThat(zoneIdsOf(out, 1002))
        .containsExactly(List.of(), List.of(DOVER), List.of(DOVER), List.of(DOVER), List.of(), List.of());
  }

  @Test
  void theFunctionCanBeSerializedBecauseFlinkShipsItToTheTaskManagers() throws Exception {
    // Flink serializes every function when the job is submitted. Anything it references through a
    // field must be serializable too.
    assertThatCode(() -> ClosureCleaner.ensureSerializable(new ZoneMatcher(SampleData.zones())))
        .doesNotThrowAnyException();
  }

  @Test
  void aSerializedAndDeserializedCopyStillMatches() throws Exception {
    ZoneMatcher copy = InstantiationUtil.clone(new ZoneMatcher(SampleData.zones()));
    AisPosition inAnchorage = position(1, 52.05, 3.70);

    List<ZoneMatch> out = match(copy, inAnchorage);

    assertThat(out).containsExactly(new ZoneMatch(inAnchorage, List.of(ANCHORAGE)));
  }

  @Test
  void duplicateZoneIdsAreRejectedWhenTheFunctionOpensNotWhenItIsConstructed() throws Exception {
    List<Zone> duplicated = List.of(SampleData.ROTTERDAM, SampleData.ROTTERDAM);

    // The constructor runs in main(), on your machine. open() runs on the TaskManager, once per
    // subtask, before the first record: that's where reference data gets checked.
    assertThatCode(() -> new ZoneMatcher(duplicated)).doesNotThrowAnyException();
    var harness = new OneInputStreamOperatorTestHarness<AisPosition, ZoneMatch>(
        new StreamMap<>(new ZoneMatcher(duplicated)));
    assertThatThrownBy(harness::open).isInstanceOf(IllegalArgumentException.class);
  }

  private static List<ZoneMatch> match(List<Zone> zones, AisPosition... positions) throws Exception {
    return match(new ZoneMatcher(zones), positions);
  }

  private static List<ZoneMatch> match(ZoneMatcher matcher, AisPosition... positions)
      throws Exception {
    try (var harness =
        new OneInputStreamOperatorTestHarness<AisPosition, ZoneMatch>(new StreamMap<>(matcher))) {
      harness.open();
      for (AisPosition p : positions) {
        harness.processElement(p, p.timestamp().toEpochMilli());
      }
      return harness.extractOutputValues();
    }
  }

  private static List<List<String>> zoneIdsOf(List<ZoneMatch> matches, int shipId) {
    return matches.stream()
        .filter(m -> m.position().shipId() == shipId)
        .map(ZoneMatch::zoneIds)
        .toList();
  }

  private static void repeat(List<List<String>> into, int times, String zoneId) {
    for (int i = 0; i < times; i++) {
      into.add(List.of(zoneId));
    }
  }

  private static AisPosition position(int shipId, double lat, double lon) {
    return new AisPosition(shipId, T, lat, lon, 5.0);
  }
}
