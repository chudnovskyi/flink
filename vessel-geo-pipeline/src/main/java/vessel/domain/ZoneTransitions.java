package vessel.domain;

import static vessel.domain.EventType.ENTER;
import static vessel.domain.EventType.EXIT;

import java.util.ArrayList;
import java.util.List;

public class ZoneTransitions {

  public static Transition transition(List<String> previous, ZoneMatch current) {
    AisPosition position = current.position();
    List<String> now = current.zoneIds();

    List<GeometryEvent> events = new ArrayList<>();
    for (String zoneId : previous) {
      if (!now.contains(zoneId)) {
        events.add(new GeometryEvent(position.shipId(), zoneId, EXIT, position.timestamp()));
      }
    }
    for (String zoneId : now) {
      if (!previous.contains(zoneId)) {
        events.add(new GeometryEvent(position.shipId(), zoneId, ENTER, position.timestamp()));
      }
    }

    return new Transition(new ArrayList<>(now), events);
  }
}
