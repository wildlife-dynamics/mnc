import pandas as pd
from wt_registry import register
from ecoscope.platform.annotations import AnyDataFrame


@register()
def compute_patrol_occupancy(conservancies: AnyDataFrame, patrol_coverage: AnyDataFrame) -> AnyDataFrame:
    """Compute the percentage of each conservancy covered by patrol activity.

    For every region in ``conservancies``, this calculates the area of overlap
    with the combined patrol coverage and expresses it as a percentage of that
    region's total area. Areas are returned in square kilometres, rounded to
    2 decimal places.

    Parameters
    ----------
    conservancies : geopandas.GeoDataFrame
        Conservancy regions. Must contain a ``name`` column and a geometry
        column. **Must be in a projected CRS whose units are metres** (e.g. a
        UTM zone).
    patrol_coverage : geopandas.GeoDataFrame
        Patrol coverage geometries. All features are unioned into a single
        coverage area before intersection. **Must be in the same projected,
        metre-based CRS as ``conservancies``.**

    Returns
    -------
    pandas.DataFrame
        One row per non-empty conservancy, with columns:
        ``conservancy_name``, ``conservancy_area_sqkm``,
        ``patrolled_area_sqkm``, and ``occupancy_percentage``.
        Regions with zero area are skipped (a message is printed).

    Notes
    -----
    A **projected** CRS is required for the areas to be meaningful. Shapely's
    ``.area`` is purely planar: it operates on the raw coordinate values with
    no knowledge of the CRS. If the geometries are in a geographic CRS such as
    EPSG:4326, the coordinates are longitude/latitude in *degrees*, so ``.area``
    returns square degrees — which vary in real-world size with latitude and
    cannot be converted to km² by dividing by 1e6. Reproject first, for example
    with ``gdf.to_crs(<projected_epsg>)``, before calling this function.

    Both GeoDataFrames must share the same CRS; otherwise the intersection is
    computed on misaligned coordinates and the results are wrong.
    """
    for gdf, label in [(conservancies, "conservancies"), (patrol_coverage, "patrol_coverage")]:
        if gdf.crs is None:
            raise ValueError(f"{label} has no CRS set; reproject to a metre-based projected CRS first.")
        if gdf.crs.is_geographic:
            raise ValueError(
                f"{label} is in a geographic CRS ({gdf.crs.to_string()}); "
                "reproject to a projected CRS in metres (e.g. a UTM zone) first."
            )

    coverage_union = patrol_coverage.geometry.union_all()
    results = []

    for _, region in conservancies.iterrows():
        region_area = region.geometry.area
        if region_area == 0:
            print(f"Region '{region['name']}' has zero area, skipping.")
            continue

        intersection = region.geometry.intersection(coverage_union)
        intersection_area = intersection.area

        # % of THIS conservancy covered by patrols
        occupancy_pct = 100 * (intersection_area / region_area)

        results.append(
            {
                "conservancy_name": region["name"],
                "conservancy_area_sqkm": round(region_area / 1_000_000, 2),
                "patrolled_area_sqkm": round(intersection_area / 1_000_000, 2),
                "occupancy_percentage": round(occupancy_pct, 2),
            }
        )

    return pd.DataFrame(results)
