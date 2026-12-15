package vessel.functions;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import vessel.domain.AisPosition;
import vessel.domain.Zone;
import vessel.domain.ZoneMatch;

public class ZoneMatcher extends RichMapFunction<AisPosition, ZoneMatch> {

  private final List<Zone> zones;

  public ZoneMatcher(List<Zone> zones) {
    this.zones = zones;
  }

  @Override
  public void open(OpenContext openContext) throws Exception {
    long uniqueZoneIds = zones.stream().map(Zone::id).distinct().count();
    if (uniqueZoneIds != zones.size()) {
      throw new IllegalArgumentException("zone ids are not equal");
    }
    super.open(openContext);
  }

  @Override
  public ZoneMatch map(AisPosition value) {
    List<String> zoneIds =
        zones.stream()
            .filter(z -> z.contains(value.lat(), value.lon()))
            .map(Zone::id)
            .collect(Collectors.toList());
    return new ZoneMatch(value, zoneIds);
  }
}
