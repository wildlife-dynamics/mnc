import geopandas as gpd
import pytest
from shapely.geometry import Point
from wt_task import task

from ecoscope.platform.tasks.results import _pydeck
from ecoscope_workflows_ext_mnc.tasks.results import create_clustered_labeled_scatterplot_layer, draw_cluster_map
from ecoscope_workflows_ext_mnc.tasks.results._cluster_map import (
    CLUSTER_LAYER_TYPE,
    DECK_WIDGETS_LIBRARY,
    ClusteredLabeledScatterplotLayerStyle,
)


@pytest.fixture
def herds():
    return gpd.GeoDataFrame(
        {"herd_size": [3, 40, 7]},
        geometry=[Point(35.0, -1.3), Point(35.01, -1.31), Point(35.2, -1.2)],
        crs=4326,
    )


def _layer(herds, **style):
    return (
        task(create_clustered_labeled_scatterplot_layer)
        .validate()
        .call(
            geodataframe=herds,
            layer_style={"get_value": "herd_size", "get_radius": "herd_size", **style},
            legend={"title": "Herd size", "values": [{"label": "Herds", "color": "#6495ed"}]},
            tooltip_columns=["herd_size"],
        )
    )


def test_layer_definition(herds):
    layer = _layer(herds)
    assert layer.layer_type == CLUSTER_LAYER_TYPE
    assert isinstance(layer.layer_style, ClusteredLabeledScatterplotLayerStyle)
    assert layer.tooltip_columns == ["herd_size"]


def test_text_style_keys_camel_cased():
    style = ClusteredLabeledScatterplotLayerStyle(text_style={"get_text_color": [255, 255, 255], "font_family": "mono"})
    dumped = style.model_dump(exclude_none=True)
    assert dumped["text_style"]["getTextColor"] == [255, 255, 255]
    assert dumped["text_style"]["fontFamily"] == "mono"
    assert "get_text_color" not in dumped["text_style"]
    assert "text_style" not in ClusteredLabeledScatterplotLayerStyle(text_style=None).model_dump(exclude_none=True)


def test_map_loads_bundle_and_restores_core_libraries(herds):
    before = list(_pydeck.PYDECK_CUSTOM_LIBRARIES)
    html = task(draw_cluster_map).validate().call(geo_layers=[_layer(herds)], tile_layers=[])
    assert DECK_WIDGETS_LIBRARY["resourceUri"] in html
    assert all(lib["resourceUri"] in html for lib in before)
    assert CLUSTER_LAYER_TYPE in html and "textStyle" in html
    assert _pydeck.PYDECK_CUSTOM_LIBRARIES == before


def test_core_libraries_restored_on_error(herds, monkeypatch):
    before = list(_pydeck.PYDECK_CUSTOM_LIBRARIES)

    def boom(**_):
        raise RuntimeError("draw failed")

    monkeypatch.setattr(_pydeck, "draw_map", boom)
    with pytest.raises(RuntimeError):
        draw_cluster_map(geo_layers=[_layer(herds)])
    assert _pydeck.PYDECK_CUSTOM_LIBRARIES == before
