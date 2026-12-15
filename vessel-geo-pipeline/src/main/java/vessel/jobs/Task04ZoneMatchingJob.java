package vessel.jobs;

import java.util.List;
import org.apache.flink.streaming.api.datastream.DataStream;
import vessel.domain.AisPosition;
import vessel.domain.Zone;
import vessel.domain.ZoneMatch;
import vessel.functions.AisCleaner;
import vessel.functions.ZoneMatcher;

public class Task04ZoneMatchingJob {

  public static DataStream<ZoneMatch> matchZones(
      DataStream<AisPosition> cleaned, List<Zone> zones) {
      return cleaned
              .map(new ZoneMatcher(zones))
              .name("zone-matcher")
              .uid("zone-matcher");
  }
}
