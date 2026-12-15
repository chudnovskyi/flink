package vessel.jobs;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

public class Task02PerVesselJob {

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = LocalEnvironments.withWebUi(2);

    DataStream<AisPosition> positions = env.fromData(SampleData.positions());
    maxSpeedSoFar(positions).print();

    env.execute("task-02");
  }

  public static DataStream<AisPosition> maxSpeedSoFar(DataStream<AisPosition> positions) {
    return positions
        .keyBy(AisPosition::shipId)
        .reduce((soFar, next) -> soFar.speedKnots() > next.speedKnots() ? soFar : next);
  }
}
