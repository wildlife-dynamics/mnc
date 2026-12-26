import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Polygon

from ecoscope_workflows_ext_mnc.tasks.io._patrols import (
    compute_patrol_occupancy,
)

UTM36S = "EPSG:32736"


class TestComputePatrolOccupancy:
    """Test cases for compute_patrol_occupancy."""

    def test_raises_when_crs_missing(self):
        conservancies = gpd.GeoDataFrame({"name": ["A"]}, geometry=[Polygon([(0, 0), (0, 10), (10, 10), (10, 0)])])
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[Polygon([(0, 0), (0, 10), (10, 10), (10, 0)])], crs=UTM36S)
        with pytest.raises(ValueError, match="no CRS"):
            compute_patrol_occupancy(conservancies, coverage)

    def test_raises_when_crs_is_geographic(self):
        conservancies = gpd.GeoDataFrame(
            {"name": ["A"]}, geometry=[Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])], crs="EPSG:4326"
        )
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])], crs="EPSG:4326")
        with pytest.raises(ValueError, match="geographic CRS"):
            compute_patrol_occupancy(conservancies, coverage)

    def test_full_overlap_yields_100_percent(self):
        square = Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])
        conservancies = gpd.GeoDataFrame({"name": ["A"]}, geometry=[square], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[square], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert result["conservancy_name"].iloc[0] == "A"
        assert result["occupancy_percentage"].iloc[0] == 100.0
        assert result["conservancy_area_sqkm"].iloc[0] == result["patrolled_area_sqkm"].iloc[0]

    def test_no_overlap_yields_zero_percent(self):
        conservancy = Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])
        coverage_geom = Polygon([(1000, 1000), (1000, 1100), (1100, 1100), (1100, 1000)])
        conservancies = gpd.GeoDataFrame({"name": ["A"]}, geometry=[conservancy], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[coverage_geom], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert result["occupancy_percentage"].iloc[0] == 0.0
        assert result["patrolled_area_sqkm"].iloc[0] == 0.0

    def test_partial_overlap_percentage(self):
        conservancy = Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])  # 100x100
        coverage_geom = Polygon([(0, 0), (0, 100), (50, 100), (50, 0)])  # half of it
        conservancies = gpd.GeoDataFrame({"name": ["A"]}, geometry=[conservancy], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[coverage_geom], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert result["occupancy_percentage"].iloc[0] == pytest.approx(50.0)

    def test_zero_area_region_is_skipped(self, capsys):
        degenerate = Polygon([(0, 0), (0, 0), (0, 0)])
        real = Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])
        conservancies = gpd.GeoDataFrame({"name": ["Empty", "Real"]}, geometry=[degenerate, real], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[real], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert list(result["conservancy_name"]) == ["Real"]
        assert "Empty" in capsys.readouterr().out

    def test_multiple_coverage_features_are_unioned(self):
        conservancy = Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])
        left_half = Polygon([(0, 0), (0, 100), (50, 100), (50, 0)])
        right_half = Polygon([(50, 0), (50, 100), (100, 100), (100, 0)])
        conservancies = gpd.GeoDataFrame({"name": ["A"]}, geometry=[conservancy], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1, 2]}, geometry=[left_half, right_half], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert result["occupancy_percentage"].iloc[0] == pytest.approx(100.0)

    def test_empty_conservancies_returns_empty_dataframe(self):
        conservancies = gpd.GeoDataFrame({"name": []}, geometry=[], crs=UTM36S)
        coverage = gpd.GeoDataFrame({"id": [1]}, geometry=[Polygon([(0, 0), (0, 10), (10, 10), (10, 0)])], crs=UTM36S)

        result = compute_patrol_occupancy(conservancies, coverage)

        assert isinstance(result, pd.DataFrame)
        assert result.empty
