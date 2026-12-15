package vessel.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class PositionValidatorTest {

  private static final Instant T = Instant.parse("2026-12-01T10:00:00Z");

  @ParameterizedTest(name = "lat={0} lon={1} speed={2} is valid")
  @CsvSource({
    "51.9, 4.4, 12.5", // a normal position
    "0.0, 0.0, 0.0", // zeros are legal values here
    "90.0, 180.0, 60.0", // upper bounds are inclusive
    "-90.0, -180.0, 0.0" // lower bounds are inclusive
  })
  void acceptsPositionsInsideTheRanges(double lat, double lon, double speed) {
    assertThat(PositionValidator.isValid(position(lat, lon, speed))).isTrue();
  }

  @ParameterizedTest(name = "lat={0} lon={1} speed={2} is invalid")
  @CsvSource({
    "90.01, 4.4, 12.5",
    "-90.01, 4.4, 12.5",
    "51.9, 180.01, 12.5",
    "51.9, -180.01, 12.5",
    "51.9, 4.4, -0.1",
    "51.9, 4.4, 60.1",
    "91.0, 4.4, 0.3", // ship 1003 in the sample data
    "51.9, 4.4, 102.0", // ship 1003 in the sample data
    "NaN, 4.4, 12.5",
    "51.9, NaN, 12.5",
    "51.9, 4.4, NaN",
    "Infinity, 4.4, 12.5",
    "51.9, -Infinity, 12.5",
    "51.9, 4.4, Infinity"
  })
  void rejectsPositionsOutsideTheRangesAndNonNumbers(double lat, double lon, double speed) {
    assertThat(PositionValidator.isValid(position(lat, lon, speed))).isFalse();
  }

  private static AisPosition position(double lat, double lon, double speed) {
    return new AisPosition(1, T, lat, lon, speed);
  }
}
