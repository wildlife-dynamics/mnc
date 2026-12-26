"""One row of patrol details per patrol, from the patrol record and Mara North's patrol info forms.

Mara North has recorded each patrol's participants, purpose and transport type in three places
over time:

- the "Patrol Information" event form (``patrol_information``), with the keys ``participants``,
  ``patrol_purpose`` and ``transport_type``;
- the "Patrol info" event form (``patrol_info``) that replaced it, with the same fields under
  ``patrolinfomation_participants``, ``patrolinfomation_patrolpurpose`` and
  ``patrolinfomation_transporttype``;
- since December 2026, the patrol record itself: each leg's ``patrol_segment_details`` holds
  ``participants``, ``patrol_purpose`` and ``transport_type``.

The event forms are linked to their patrol through the event's ``patrols`` list. All three store
choice codes (``cattle_monitoring``, ``jane_doe``) from the same EarthRanger choice lists, so one
lookup (``get_choice_names``) names them all.
"""

import json
from typing import Annotated, Any, cast

import pandas as pd
from ecoscope.platform.annotations import AnyDataFrame
from pydantic import Field
from pydantic.json_schema import SkipJsonSchema
from wt_registry import register

FIELDS = ("transport_type", "patrol_purpose", "participants")

# The key each field is stored under, per source. The patrol record and the first form use the
# same keys.
FIELD_KEYS: dict[str, tuple[str, ...]] = {
    "transport_type": ("transport_type", "patrolinfomation_transporttype"),
    "patrol_purpose": ("patrol_purpose", "patrolinfomation_patrolpurpose"),
    "participants": ("participants", "patrolinfomation_participants"),
}

DEFAULT_FORM_EVENT_TYPES = ["patrol_info", "patrol_information"]

# The EarthRanger choice list behind each field, on the patrol record and on both forms.
DEFAULT_CHOICE_FIELDS = {
    "transport_type": "patrol_transport",
    "patrol_purpose": "patrol_purpose",
    "participants": "Employee_list",
}

SOURCE_RECORD = "Patrol record"
SOURCE_FORM = "Patrol info form"
OUTPUT_COLUMNS = ["patrol_id", *FIELDS, "details_source"]


def _as_dict(value: Any) -> dict:
    """A details value as a dict: JSON strings are parsed, anything else empty becomes {}."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _as_list(value: Any) -> list:
    """A list-like value (list, tuple, numpy array, single string) as a list; empty values as []."""
    if value is None:
        return []
    if isinstance(value, str):
        return [value] if value.strip() else []
    if isinstance(value, (list, tuple)):
        return list(value)
    if hasattr(value, "tolist"):
        return list(value.tolist())
    return [value]


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple)) or hasattr(value, "tolist"):
        return len(_as_list(value)) == 0
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _field(details: dict, field: str) -> Any:
    for key in FIELD_KEYS[field]:
        value = details.get(key)
        if not _is_empty(value):
            return value
    return None


def readable_code(value: Any) -> Any:
    """A stored choice code as a label: ``cattle_monitoring`` becomes ``Cattle Monitoring``."""
    if not isinstance(value, str) or not value.strip():
        return value
    return " ".join(value.replace("_", " ").split()).title()


def _namer(choice_names: pd.DataFrame | None, choice_fields: dict[str, str], readable_codes: bool):
    """A function (field, code) -> name: the choice list's display name, matched exactly and then
    ignoring case, else the code made readable (or left as stored)."""
    exact: dict[tuple[str, str], str] = {}
    loose: dict[tuple[str, str], str] = {}
    if choice_names is not None and not choice_names.empty:
        for field, value, display in zip(choice_names["field"], choice_names["value"], choice_names["display"]):
            exact.setdefault((str(field), str(value)), str(display))
            loose.setdefault((str(field), str(value).strip().casefold()), str(display))

    def name(field: str, value: Any) -> Any:
        if not isinstance(value, str) or not value.strip():
            return value
        list_name = choice_fields.get(field)
        if list_name is not None:
            found = exact.get((list_name, value)) or loose.get((list_name, value.strip().casefold()))
            if found:
                return found
        return readable_code(value) if readable_codes else value

    return name


def _unique(values: list) -> list:
    out: list = []
    for value in values:
        if value not in out:
            out.append(value)
    return out


def _record_rows(patrol_legs: pd.DataFrame) -> list[dict]:
    needed = {"patrol_id", "patrol_segment_details"}
    if patrol_legs is None or patrol_legs.empty or not needed <= set(patrol_legs.columns):
        return []
    legs = patrol_legs
    if "segment_start" in legs.columns:
        legs = legs.assign(_order=pd.to_datetime(legs["segment_start"], utc=True, errors="coerce"))
        legs = legs.sort_values("_order", kind="stable")
    rows = []
    for patrol_id, raw in zip(legs["patrol_id"], legs["patrol_segment_details"]):
        details = _as_dict(raw)
        if patrol_id is None or not details:
            continue
        rows.append({"patrol_id": str(patrol_id), "source": SOURCE_RECORD, "details": details})
    return rows


def _form_rows(events: pd.DataFrame, form_event_types: list[str]) -> list[dict]:
    needed = {"event_type", "event_details", "patrols"}
    if events is None or events.empty or not needed <= set(events.columns):
        return []
    forms = events[events["event_type"].isin(form_event_types)]
    if "time" in forms.columns:
        forms = forms.assign(_order=pd.to_datetime(forms["time"], utc=True, errors="coerce"))
        forms = forms.sort_values("_order", kind="stable")
    rows = []
    for patrols, raw in zip(forms["patrols"], forms["event_details"]):
        details = _as_dict(raw)
        if not details:
            continue
        # An event can be linked to more than one patrol; each of them gets the form.
        for patrol_id in _as_list(patrols):
            if not _is_empty(patrol_id):
                rows.append({"patrol_id": str(patrol_id), "source": SOURCE_FORM, "details": details})
    return rows


@register()
def get_patrol_details(
    patrol_legs: Annotated[
        AnyDataFrame,
        Field(
            description="Patrol legs, as returned by get_patrol_segments_from_patrols_df: patrol_id, "
            "segment_start and patrol_segment_details.",
            exclude=True,
        ),
    ],
    events: Annotated[
        AnyDataFrame,
        Field(
            description="Events that include the patrol info forms (event_type, time, event_details, patrols). "
            "Other event types are ignored.",
            exclude=True,
        ),
    ],
    form_event_types: Annotated[
        list[str],
        Field(description="The event types of the patrol info forms, newest first."),
    ] = DEFAULT_FORM_EVENT_TYPES,
    readable_codes: Annotated[
        bool,
        Field(
            description="Show a code that no choice list names as a label (cattle_monitoring becomes "
            "Cattle Monitoring)."
        ),
    ] = True,
    choice_names: Annotated[
        AnyDataFrame | SkipJsonSchema[None],
        Field(
            description="The names of the codes, as returned by get_choice_names (field, value, display). "
            "Leave empty to make the codes readable instead.",
            exclude=True,
        ),
    ] = None,
    choice_fields: Annotated[
        dict[str, str],
        Field(description="The choice list that names each field: transport_type, patrol_purpose, participants."),
    ] = DEFAULT_CHOICE_FIELDS,
) -> AnyDataFrame:
    """One row per patrol with its transport type, patrol purpose and participants.

    The patrol record's own details come first; each field missing there is taken from the
    patrol's earliest patrol info form (old or new form). Participants are the people named in
    the record and in every form linked to the patrol, each once, in the order first seen.
    Patrols with no details anywhere are left out.

    Codes are named from ``choice_names`` (EarthRanger's display names, e.g. ``hwc_response`` as
    "HWC response"), whichever source they came from; a code no list names is made readable when
    ``readable_codes`` is set.

    Returns:
        Columns ``patrol_id``, ``transport_type``, ``patrol_purpose``, ``participants`` (a list)
        and ``details_source`` ("Patrol record", "Patrol info form", or both joined by " + ").
    """
    rows = _record_rows(cast(pd.DataFrame, patrol_legs)) + _form_rows(cast(pd.DataFrame, events), form_event_types)
    if not rows:
        return cast(AnyDataFrame, pd.DataFrame(columns=OUTPUT_COLUMNS))

    merged: dict[str, dict] = {}
    for row in rows:  # records first, then forms; each sorted oldest first
        patrol = merged.setdefault(
            row["patrol_id"],
            {
                "patrol_id": row["patrol_id"],
                "transport_type": None,
                "patrol_purpose": None,
                "participants": [],
                "sources": [],
            },
        )
        used = False
        for field in ("transport_type", "patrol_purpose"):
            value = _field(row["details"], field)
            if patrol[field] is None and value is not None:
                patrol[field] = value
                used = True
        for person in _as_list(_field(row["details"], "participants")):
            if not _is_empty(person) and person not in patrol["participants"]:
                patrol["participants"].append(person)
                used = True
        if used and row["source"] not in patrol["sources"]:
            patrol["sources"].append(row["source"])

    out = pd.DataFrame(
        [
            {
                "patrol_id": p["patrol_id"],
                "transport_type": p["transport_type"],
                "patrol_purpose": p["patrol_purpose"],
                "participants": p["participants"],
                "details_source": " + ".join(p["sources"]),
            }
            for p in merged.values()
            if p["sources"]
        ],
        columns=OUTPUT_COLUMNS,
    )
    if not out.empty:
        name = _namer(cast(pd.DataFrame, choice_names), choice_fields, readable_codes)
        out["transport_type"] = out["transport_type"].map(lambda v: name("transport_type", v))
        out["patrol_purpose"] = out["patrol_purpose"].map(lambda v: name("patrol_purpose", v))
        # Two codes can carry the same name; each person is listed once.
        out["participants"] = out["participants"].map(lambda people: _unique([name("participants", p) for p in people]))
    return cast(AnyDataFrame, out.reset_index(drop=True))
