package vessel.domain;

import java.time.Instant;

/**
 * One AIS position report. A simplified version of GE's {@code AISMessage}: GE keys everything by
 * {@code shipId} (Kpler's internal vessel id), so we do too.
 */
public record AisPosition(int shipId, Instant timestamp, double lat, double lon, double speedKnots) {}
