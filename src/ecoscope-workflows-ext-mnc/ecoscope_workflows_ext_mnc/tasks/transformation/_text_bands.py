"""Group numbers into fixed, labelled bands, and join several columns into one line of text."""

from typing import Annotated

import pandas as pd
from ecoscope.platform.annotations import AnyDataFrame
from pydantic import BaseModel, Field
from pydantic.json_schema import SkipJsonSchema
from wt_registry import register


class ValueBand(BaseModel):
    """One band: values from ``min`` to ``max``, both included. Leave ``max`` empty for no upper end."""

    label: Annotated[str, Field(description="The band's name, e.g. 2–5.")]
    min: Annotated[float, Field(description="The smallest value in the band.")]
    max: Annotated[float | SkipJsonSchema[None], Field(description="The largest value in the band.")] = None


@register()
def label_value_bands(
    df: Annotated[AnyDataFrame, Field(description="The table to label.", exclude=True)],
    column: Annotated[str, Field(description="The numeric column to group.")],
    bands: Annotated[list[ValueBand], Field(description="The bands, in the order to show them.")],
    output_column: Annotated[str, Field(description="The new column holding each row's band.")],
) -> AnyDataFrame:
    """
    Label each row with the first band its value falls in. The bands are the same every run, so
    charts of them compare from month to month. A value that isn't a number, or falls outside
    every band, is left blank.
    """
    values = pd.to_numeric(df[column], errors="coerce")
    labels = pd.Series(pd.NA, index=df.index, dtype="object")
    for band in reversed([ValueBand.model_validate(b) for b in bands]):
        inside = values >= band.min
        if band.max is not None:
            inside &= values <= band.max
        labels = labels.mask(inside, band.label)
    out = df.copy()
    out[output_column] = labels
    return out


def _clean(value) -> str | None:
    if value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = " ".join(str(value).split())
    return text or None


@register()
def combine_columns_as_text(
    df: Annotated[AnyDataFrame, Field(description="The table to add the text to.", exclude=True)],
    columns: Annotated[list[str], Field(description="The columns to join, in order. Missing ones are skipped.")],
    output_column: Annotated[str, Field(description="The new text column.")],
    separator: Annotated[str, Field(description="Put between the values.")] = "; ",
    include_column_names: Annotated[bool, Field(description="Write each value as 'Column: value'.")] = True,
    max_length: Annotated[
        int | SkipJsonSchema[None],
        Field(description="Cut each value to this many characters, ending with an ellipsis."),
    ] = None,
) -> AnyDataFrame:
    """
    Join the filled-in values of several columns into one line of text per row, e.g.
    "Cause: Arson; Status: Active". Empty values and columns the table doesn't have are left
    out, so rows of different kinds (a fire, a snare) can share one Details column.
    """
    present = [c for c in columns if c in df.columns]

    def _row(row: pd.Series) -> str:
        parts = []
        for col in present:
            text = _clean(row[col])
            if text is None:
                continue
            if max_length is not None and len(text) > max_length:
                text = text[: max_length - 1].rstrip() + "…"
            parts.append(f"{col}: {text}" if include_column_names else text)
        return separator.join(parts)

    out = df.copy()
    out[output_column] = df.apply(_row, axis=1) if present and len(df) else ""
    return out
