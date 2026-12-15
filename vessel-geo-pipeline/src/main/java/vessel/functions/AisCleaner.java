package vessel.functions;

import java.time.Instant;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import vessel.domain.AisPosition;
import vessel.domain.PositionValidator;

/** Drops invalid, duplicate and out-of-order positions, per ship. */
public class AisCleaner extends KeyedProcessFunction<Integer, AisPosition, AisPosition> {

  private transient ValueState<Instant> lastAcceptedTimestamp;

  @Override
  public void open(OpenContext openContext) {
    lastAcceptedTimestamp =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("lastAcceptedTimestamp", Types.INSTANT));
  }

  @Override
  public void processElement(AisPosition position, Context ctx, Collector<AisPosition> out)
      throws Exception {
    if (!PositionValidator.isValid(position)) {
      System.out.println("[ERROR] Invalid position: " + position);
      return;
    }

    Instant last = lastAcceptedTimestamp.value();
    boolean isNewer = last == null || position.timestamp().isAfter(last);
    if (!isNewer) {
      System.out.println("[ERROR] Old position: " + position);
      return;
    }

    System.out.println("[INFO] Cleaning position: " + position);
    // Only accepted positions move the state, so an invalid or stale one can't block later ones.
    lastAcceptedTimestamp.update(position.timestamp());
    out.collect(position);
  }
}
