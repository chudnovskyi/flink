package vessel.jobs;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import vessel.data.SampleData;
import vessel.domain.AisPosition;
import vessel.domain.GeometryEvent;
import vessel.domain.ZoneMatch;
import vessel.functions.GeometryEventsDetector;

public class Task05GeometryEventsJob {

  public static void main(String[] args) throws Exception {
    StreamExecutionEnvironment env = LocalEnvironments.withWebUi(2);

    DataStream<AisPosition> positions = env.fromData(SampleData.positions());
    DataStream<AisPosition> cleaned = Task03CleaningJob.clean(positions);
    DataStream<ZoneMatch> matches = Task04ZoneMatchingJob.matchZones(cleaned, SampleData.zones());
    detect(matches).print();

    env.execute("task-05");
  }

  public static DataStream<GeometryEvent> detect(DataStream<ZoneMatch> matches) {
    return matches
        .keyBy(match -> match.position().shipId())
        .process(new GeometryEventsDetector())
        .name("geometry-events-detector")
        .uid("geometry-events-detector");
  }
}
