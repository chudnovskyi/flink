package vessel.domain;

public final class PositionValidator {

  private static final double MAX_LAT = 90;
  private static final double MAX_LON = 180;
  private static final double MAX_SPEED_KNOTS = 60;

  private PositionValidator() {}

  public static boolean isValid(AisPosition p) {
    return isBetween(p.lat(), -MAX_LAT, MAX_LAT)
        && isBetween(p.lon(), -MAX_LON, MAX_LON)
        && isBetween(p.speedKnots(), 0, MAX_SPEED_KNOTS);
  }

  private static boolean isBetween(double value, double min, double max) {
    return value >= min && value <= max;
  }
}
