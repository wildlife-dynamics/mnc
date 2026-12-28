import geopandas as gpd
import pytest
from wt_registry.jsonschema import jsonschema_from_task_func

from ecoscope_workflows_ext_mnc.tasks.io import MNC_FILES, load_mnc_file


def test_conservancy_layer_loads():
    gdf = gpd.read_file(load_mnc_file("mnc_conservancy.gpkg"))
    assert gdf.crs.to_epsg() == 4326
    assert {"name", "grazing_zone", "block"} <= set(gdf.columns)
    assert "Mara North Conservancy" in set(gdf["name"])
    assert "Conservancy" in set(gdf["grazing_zone"])


def test_parcels_layer_loads():
    gdf = gpd.read_file(load_mnc_file("mnc_across_the_river_parcels.gpkg"))
    assert len(gdf) > 0
    assert gdf.crs is not None
    assert "NAME" in gdf.columns


def test_unknown_file_rejected():
    with pytest.raises(ValueError, match="Unknown MNC file"):
        load_mnc_file("../../secrets.txt")


def test_filename_is_an_enum_in_the_schema():
    schema = jsonschema_from_task_func(load_mnc_file)
    assert schema["properties"]["filename"]["enum"] == list(MNC_FILES)
