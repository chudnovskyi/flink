package vessel.data;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import vessel.domain.AisPosition;
import vessel.domain.Zone;
import vessel.domain.ZoneType;

/**
 * A small, hand-written AIS scenario around Rotterdam and the Dover Strait on 1 Dec 2026, so every
 * task has an expected result you can check by hand. Positions are listed in ARRIVAL order, which
 * is not always event-time order (see ship 1003).
 *
 * <ul>
 *   <li>1001 "Aurora", tanker: waits at Maas Anchorage, berths in Rotterdam, leaves.
 *   <li>1002 "Borealis", bulker: transits the Dover Strait without stopping.
 *   <li>1003 "Cirrus", coaster: noisy AIS (duplicate, out-of-order, invalid lat and speed), then
 *       goes dark inside the anchorage after 03:10.
 * </ul>
 */
public final class SampleData {

  public static final Instant DAY = Instant.parse("2026-12-01T00:00:00Z");

  public static final Zone ROTTERDAM =
      new Zone("NLRTM", "Rotterdam", ZoneType.PORT, 51.85, 51.98, 3.95, 4.55);
  public static final Zone MAAS_ANCHORAGE =
      new Zone("NLRTM-ANCH", "Maas Anchorage", ZoneType.ANCHORAGE, 51.99, 52.10, 3.60, 3.94);
  public static final Zone DOVER_STRAIT =
      new Zone("DOVER", "Dover Strait", ZoneType.CHECKPOINT, 50.90, 51.20, 1.20, 1.80);

  private SampleData() {}

  public static List<Zone> zones() {
    return List.of(ROTTERDAM, MAAS_ANCHORAGE, DOVER_STRAIT);
  }

  public static List<AisPosition> positions() {
    return List.of(
        p(1001, "00:00", 52.20, 3.40, 12.0),
        p(1002, "00:00", 50.80, 1.00, 14.0),
        p(1003, "00:10", 51.70, 3.50, 10.0),
        p(1001, "00:30", 52.05, 3.70, 8.0), //  enters Maas Anchorage
        p(1002, "00:30", 50.95, 1.30, 14.5), // enters Dover Strait
        p(1003, "00:40", 52.02, 3.80, 7.0), //  enters Maas Anchorage
        p(1003, "00:40", 52.02, 3.80, 7.0), //  exact duplicate
        p(1001, "01:00", 52.05, 3.71, 0.3),
        p(1002, "01:00", 51.05, 1.50, 14.2),
        p(1001, "01:30", 52.05, 3.71, 0.2),
        p(1002, "01:30", 51.15, 1.70, 13.9),
        p(1003, "01:40", 52.03, 3.82, 0.4),
        p(1003, "01:10", 52.03, 3.81, 2.0), //  arrives 30 min late, after 01:40
        p(1001, "02:00", 52.05, 3.71, 0.1),
        p(1002, "02:00", 51.30, 1.95, 14.1), // leaves Dover Strait
        p(1003, "02:10", 91.00, 3.82, 0.3), //  invalid latitude
        p(1001, "02:30", 52.04, 3.75, 0.2),
        p(1002, "02:30", 51.45, 2.30, 14.0),
        p(1003, "02:40", 52.03, 3.82, 102.0), // invalid speed
        p(1001, "03:00", 52.00, 3.90, 6.0),
        p(1003, "03:10", 52.03, 3.82, 0.3), //  last message, then dark
        p(1001, "03:30", 51.95, 4.05, 7.0), //  leaves anchorage, enters Rotterdam
        p(1001, "04:00", 51.90, 4.30, 2.0),
        p(1001, "04:30", 51.90, 4.40, 0.1),
        p(1001, "05:00", 51.90, 4.40, 0.0),
        p(1001, "06:00", 51.90, 4.40, 0.0),
        p(1001, "07:00", 51.90, 4.40, 0.2),
        p(1001, "08:00", 51.92, 4.20, 5.0),
        p(1001, "08:30", 51.97, 3.98, 9.0),
        p(1001, "09:00", 52.15, 3.50, 13.0)); // leaves Rotterdam
  }

  private static AisPosition p(int shipId, String hhmm, double lat, double lon, double speed) {
    String[] parts = hhmm.split(":");
    Instant timestamp =
        DAY.plus(Duration.ofHours(Integer.parseInt(parts[0])))
            .plus(Duration.ofMinutes(Integer.parseInt(parts[1])));
    return new AisPosition(shipId, timestamp, lat, lon, speed);
  }
}
