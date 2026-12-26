"""The names EarthRanger shows for the codes in a site's choice lists."""

from typing import Annotated, cast

import pandas as pd
from ecoscope.platform.annotations import AnyDataFrame
from ecoscope.platform.connections import EarthRangerSource, as_backends
from pydantic import Field
from wt_registry import register

CHOICE_NAME_COLUMNS = ["field", "value", "display"]
PAGE_SIZE = 1000


def _choice_pages(api, field: str) -> list[dict]:
    """Every choice in one list, active or not, following the API's pages."""
    results: list[dict] = []
    page = 1
    while True:
        response = api._get(
            "choices",
            params={"field": field, "include_inactive": "true", "page_size": PAGE_SIZE, "page": page},
        )
        if isinstance(response, list):  # an unpaged answer
            return results + response
        results.extend((response or {}).get("results") or [])
        if not (response or {}).get("next"):
            return results
        page += 1


@register(tags=["io"])
def get_choice_names(
    client: EarthRangerSource,
    choice_fields: Annotated[
        list[str],
        Field(description="The choice lists to read, by their field name, e.g. patrol_purpose or Employee_list."),
    ],
) -> AnyDataFrame:
    """The display name of every code in the given EarthRanger choice lists.

    Inactive choices are included, so a code that was retired (a ranger who has left) still gets
    its name. A list that can't be read is skipped with a message, and its codes keep their stored
    value downstream.

    Returns:
        Columns ``field`` (the choice list), ``value`` (the stored code) and ``display``.
    """
    api = as_backends(client).api
    rows = []
    for field in choice_fields:
        try:
            choices = _choice_pages(api, field)
        except Exception as e:  # one unreadable list shouldn't stop the report
            print(f"Choice list '{field}' could not be read ({e}); its codes are shown as stored.")
            continue
        for choice in choices:
            value, display = choice.get("value"), choice.get("display")
            if value is not None and display:
                rows.append({"field": field, "value": str(value), "display": str(display)})
    return cast(AnyDataFrame, pd.DataFrame(rows, columns=CHOICE_NAME_COLUMNS))
