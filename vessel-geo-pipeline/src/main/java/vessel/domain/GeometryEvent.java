package vessel.domain;

import java.time.Instant;

public record GeometryEvent(int shipId, String zoneId, EventType type, Instant timestamp) {}
