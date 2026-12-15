package vessel.domain;

import java.util.List;

public record ZoneMatch(AisPosition position, List<String> zoneIds) {}
