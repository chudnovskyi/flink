package vessel.jobs;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import vessel.data.SampleData;
import vessel.domain.AisPosition;
import vessel.functions.AisCleaner;

public class Task03CleaningJob {

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = LocalEnvironments.withWebUi(2);

    DataStreamSource<AisPosition> positions = env.fromData(SampleData.positions());
    clean(positions).print();

    env.execute("task-03");
  }

  public static DataStream<AisPosition> clean(DataStream<AisPosition> positions) {
    return positions
        .keyBy(AisPosition::shipId)
        .process(new AisCleaner())
        .name("ais-cleaner")
        .uid("ais-cleaner");
  }
}
