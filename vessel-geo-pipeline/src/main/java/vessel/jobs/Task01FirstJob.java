package vessel.jobs;

import org.apache.flink.streaming.api.datastream.DataStream;
import vessel.domain.AisPosition;

class Task01FirstJob {

    public static DataStream<String> describeFastPositions(DataStream<AisPosition> positions) {
        return positions
                .filter(p -> p.speedKnots() > 5)
                .map(p -> "%s %s %s kn".formatted(p.shipId(), p.timestamp(), p.speedKnots()));
    }
}
