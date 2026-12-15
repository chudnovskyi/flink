package vessel.domain;

import java.io.Serializable;

/**
 * A geospatial zone. Real Kpler zones are polygons (GE matches them with JTS through an R-tree
 * index, see {@code geometry_events/GeospatialAssetIndex}). A bounding box keeps the geometry
 * trivial so the focus stays on Flink.
 */
public record Zone(
    String id,
    String name,
    ZoneType type,
    double minLat,
    double maxLat,
    double minLon,
    double maxLon)
    implements Serializable {

  public boolean contains(double lat, double lon) {
    return lat >= minLat && lat <= maxLat && lon >= minLon && lon <= maxLon;
  }
}
