package vessel.functions;

import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import vessel.domain.GeometryEvent;
import vessel.domain.Transition;
import vessel.domain.ZoneMatch;
import vessel.domain.ZoneTransitions;

public class GeometryEventsDetector
    extends KeyedProcessFunction<Integer, ZoneMatch, GeometryEvent> {

  private transient ValueState<List<String>> previousZones;

  @Override
  public void open(OpenContext openContext) {
    previousZones =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("previous-zones", Types.LIST(Types.STRING)));
  }

  @Override
  public void processElement(ZoneMatch value, Context ctx, Collector<GeometryEvent> out)
      throws Exception {
    List<String> previous = previousZones.value();
    Transition transition =
        ZoneTransitions.transition(previous == null ? List.of() : previous, value);

    previousZones.update(transition.nextState());
    transition.events().forEach(out::collect);
  }
}
