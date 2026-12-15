package vessel.jobs;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import vessel.data.SampleData;
import vessel.domain.AisPosition;

public class Task01FirstJob {

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = LocalEnvironments.withWebUi(2);

    DataStream<AisPosition> positions = env.fromData(SampleData.positions());
    describeFastPositions(positions).print();

    env.execute("task-01");
  }

  public static DataStream<String> describeFastPositions(DataStream<AisPosition> positions) {
    return positions
        .filter(p -> p.speedKnots() > 5.0)
        .map(p -> "%s %s %s kn".formatted(p.shipId(), p.timestamp(), p.speedKnots()));
  }
}
