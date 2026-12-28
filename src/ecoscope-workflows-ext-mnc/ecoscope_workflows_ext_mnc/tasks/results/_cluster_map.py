"""A herd-size layer whose nearby points merge into one labelled circle, and the map that draws it.

The layer type, ClusteredLabeledScatterplotLayer, lives in a small deck.gl bundle (the same
one, at the same commit, that ext-big-life uses). Core's ``draw_map`` draws every other part
of the map: tile layers, legends, hover tooltips and the view. ``draw_cluster_map`` only adds
the bundle to the libraries the map page loads.
"""

from typing import Annotated, Tuple

from ecoscope.platform.annotations import AdvancedField, AnyGeoDataFrame
from ecoscope.platform.tasks.results import _pydeck
from ecoscope.platform.tasks.results._map_utils import TileLayer
from ecoscope.platform.tasks.results._pydeck import (
    AlignmentBaseline,
    BitmapLayerDefinition,
    ColorAccessor,
    FloatAccessor,
    LayerStyleBase,
    LegendDefinition,
    LegendStyle,
    PydeckLayerDefinition,
    PydeckString,
    TextAnchor,
    UnitType,
    ViewState,
)
from pydantic import BaseModel, Field
from pydantic.json_schema import SkipJsonSchema
from wt_registry import register

# https://github.com/ttemu34/my-deck-widgets at tag v0.1.0, pinned to the commit so the code a
# map loads can't change under it. ext-big-life pins the same commit.
DECK_WIDGETS_LIBRARY = {
    "libraryName": "myDeckWidgets",
    "resourceUri": "https://cdn.jsdelivr.net/gh/ttemu34/my-deck-widgets@d9f967e711b205b809f7caaa6ba7f9465d8cb9a6/dist/bundle.js",
}
CLUSTER_LAYER_TYPE = "ClusteredLabeledScatterplotLayer"


def _camel_case(name: str) -> str:
    head, *tail = name.split("_")
    return head + "".join(word.title() for word in tail)


class ClusterLabelStyle(BaseModel):
    """Style of the number drawn on each circle."""

    get_text_color: Annotated[SkipJsonSchema[list[int]] | SkipJsonSchema[None], AdvancedField(default=None)] = None
    text_size: Annotated[float, AdvancedField(default=12)] = 12
    scale_text_to_radius: Annotated[bool, AdvancedField(default=True)] = True
    size_units: Annotated[UnitType, AdvancedField(default="pixels")] = "pixels"
    font_family: Annotated[PydeckString, AdvancedField(default="Monaco, monospace")] = "Monaco, monospace"
    font_weight: Annotated[PydeckString | SkipJsonSchema[None], AdvancedField(default=None)] = None
    outline_width: Annotated[float | SkipJsonSchema[None], AdvancedField(default=None)] = None
    outline_color: Annotated[
        Tuple[float, float, float, float] | SkipJsonSchema[None],
        AdvancedField(default=None),
    ] = None
    get_text_anchor: Annotated[TextAnchor, AdvancedField(default="middle")] = "middle"
    get_alignment_baseline: Annotated[AlignmentBaseline, AdvancedField(default="center")] = "center"


class ClusteredLabeledScatterplotLayerStyle(LayerStyleBase):
    """
    Circles labelled with a value (a herd size, say). Circles that would touch on screen merge
    into one circle labelled with the sum of their values; they split again as the map zooms in.
    Set ``text_style`` to None for circles without labels.
    """

    get_position: Annotated[str, AdvancedField(default="geometry.coordinates")] = "geometry.coordinates"
    get_value: Annotated[FloatAccessor, AdvancedField(default="value")] = "value"
    aggregate: Annotated[bool, AdvancedField(default=True)] = True
    cluster_padding: Annotated[float, AdvancedField(default=1.0, ge=0)] = 1.0
    cluster_max_radius: Annotated[float, AdvancedField(default=64)] = 64
    get_fill_color: Annotated[ColorAccessor | SkipJsonSchema[None], AdvancedField(default=None)] = None
    get_line_color: Annotated[ColorAccessor | SkipJsonSchema[None], AdvancedField(default=None)] = None
    get_radius: Annotated[FloatAccessor | SkipJsonSchema[None], AdvancedField(default=5)] = 5
    get_line_width: Annotated[FloatAccessor | SkipJsonSchema[None], AdvancedField(default=1)] = 1
    radius_units: Annotated[UnitType, AdvancedField(default="pixels")] = "pixels"
    radius_scale: Annotated[float, AdvancedField(default=1)] = 1
    radius_min_pixels: Annotated[float, AdvancedField(default=0)] = 0
    radius_max_pixels: Annotated[float | SkipJsonSchema[None], AdvancedField(default=None)] = None
    line_width_units: Annotated[UnitType, AdvancedField(default="pixels")] = "pixels"
    line_width_scale: Annotated[float, AdvancedField(default=1)] = 1
    line_width_min_pixels: Annotated[float, AdvancedField(default=0)] = 0
    line_width_max_pixels: Annotated[float | SkipJsonSchema[None], AdvancedField(default=None)] = None
    stroked: Annotated[bool, AdvancedField(default=True)] = True
    filled: Annotated[bool, AdvancedField(default=True)] = True
    text_style: Annotated[
        ClusterLabelStyle | SkipJsonSchema[None],
        AdvancedField(default=ClusterLabelStyle()),
    ] = ClusterLabelStyle()

    def model_dump(self, **kwargs):
        # pydeck camel-cases a layer's own keyword names but passes a nested style dict through
        # as it is; the bundle reads textStyle's keys in camelCase too.
        dumped = super().model_dump(**kwargs)
        if isinstance(dumped.get("text_style"), dict):
            dumped["text_style"] = {_camel_case(k): v for k, v in dumped["text_style"].items()}
        return dumped


@register()
def create_clustered_labeled_scatterplot_layer(
    geodataframe: Annotated[
        AnyGeoDataFrame,
        Field(description="The points to draw, with the column the labels sum.", exclude=True),
    ],
    layer_style: Annotated[
        ClusteredLabeledScatterplotLayerStyle | SkipJsonSchema[None],
        AdvancedField(default=ClusteredLabeledScatterplotLayerStyle(), description="Style arguments for the layer."),
    ] = None,
    legend: Annotated[
        LegendDefinition | SkipJsonSchema[None],
        AdvancedField(default=None, description="If present, includes this layer in the map legend."),
    ] = None,
    tooltip_columns: Annotated[
        list[str] | SkipJsonSchema[None],
        AdvancedField(default=None, description="Columns to show on hover. None shows all."),
    ] = None,
) -> Annotated[PydeckLayerDefinition, Field()]:
    """
    A layer of circles labelled with a value, merging circles that touch into one labelled with
    their sum. Merging runs in the browser over the points themselves, so the layer takes a
    geodataframe, not a URL. Draw it with ``draw_cluster_map``.
    """
    return PydeckLayerDefinition(
        layer_type=CLUSTER_LAYER_TYPE,
        layer_style=layer_style or ClusteredLabeledScatterplotLayerStyle(),
        legend=legend,
        geodataframe=geodataframe,
        tooltip_columns=tooltip_columns,
    )


@register()
def draw_cluster_map(
    geo_layers: Annotated[
        PydeckLayerDefinition | list[PydeckLayerDefinition] | SkipJsonSchema[None],
        Field(description="A list of map layers to add to the map.", exclude=True),
    ] = None,
    tile_layers: Annotated[
        list[TileLayer | BitmapLayerDefinition] | SkipJsonSchema[None],
        Field(description="A list of tile layers (base maps and/or overlays)."),
    ] = None,
    static: Annotated[bool, Field(description="Set to true to disable map pan/zoom.")] = False,
    title: Annotated[
        str | SkipJsonSchema[None],
        AdvancedField(default="", description="The title drawn on the map itself."),
    ] = None,
    legend_style: Annotated[
        LegendStyle | SkipJsonSchema[None],
        AdvancedField(default=LegendStyle(), description="Additional arguments for configuring the legend."),
    ] = None,
    max_zoom: Annotated[int, AdvancedField(default=20, description="The maximum zoom level of the map.")] = 20,
    view_state: Annotated[
        ViewState | SkipJsonSchema[None],
        AdvancedField(default=ViewState(), description="Manually set the view state of the map."),
    ] = None,
    widget_id: Annotated[
        str | SkipJsonSchema[None],
        Field(description="The id of the dashboard widget this map belongs to.", exclude=True),
    ] = None,
) -> Annotated[str, Field()]:
    """
    Core's ``draw_map``, as HTML, with the bundle that defines ClusteredLabeledScatterplotLayer
    loaded alongside core's own deck.gl extensions.
    """
    core_libraries = _pydeck.PYDECK_CUSTOM_LIBRARIES
    # draw_map reads this module setting when it runs; it's put back straight after.
    _pydeck.PYDECK_CUSTOM_LIBRARIES = [*core_libraries, DECK_WIDGETS_LIBRARY]
    try:
        html = _pydeck.draw_map(
            geo_layers=geo_layers,
            tile_layers=tile_layers,
            static=static,
            output_type="html",
            title=title,
            legend_style=legend_style,
            max_zoom=max_zoom,
            view_state=view_state,
            widget_id=widget_id,
        )
    finally:
        _pydeck.PYDECK_CUSTOM_LIBRARIES = core_libraries
    assert isinstance(html, str)
    return html


__all__ = [
    "ClusterLabelStyle",
    "ClusteredLabeledScatterplotLayerStyle",
    "create_clustered_labeled_scatterplot_layer",
    "draw_cluster_map",
]
