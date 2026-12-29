"""The MNC overall report as a Word document, filled from the report's own tables and images.

The template (``mara_north_event_template.docx``, shipped in ext-mnc's data folder) is a
docxtpl document with placeholders such as ``{{ no_of_lion_events }}`` and table loops such as
``{% tr for row in patrol_efforts %}``. Its placeholder names predate the current MNC
workflows, so this module maps each output of the overall report (a CSV or PNG, found by file
name) onto the placeholder it fills.
"""

import io
import re
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import unquote

import pandas as pd
from pydantic import Field
from wt_registry import register
from wt_task.skip import SkippedDependencyFallback, SkipSentinel

from ecoscope.platform.serde import _persist_bytes
from ecoscope.platform.tasks.filter._filter import TimeRange
from ecoscope_workflows_ext_custom.tasks.io._path_utils import remove_file_scheme
from ecoscope_workflows_ext_custom.tasks.io._storage import as_readable, read_bytes

# Template image placeholder -> file name (without extension) of the PNG that fills it.
IMAGES: dict[str, str] = {
    # Weather (the template has no place for the relative humidity chart)
    "temperature_chart": "temperature_readings_over_time",
    "precipitation_chart": "precipitation_readings_over_time",
    "atmospheric_pressure_chart": "atmospheric_pressure_readings_over_time",
    "wind_gusts_chart": "wind_gusts_readings_over_time",
    "wind_speed_chart": "wind_speed_readings_over_time",
    "soil_temperature_chart": "soil_temperature_readings_over_time",
    # Patrol effort
    "total_events_chart": "events_recorded_chart",
    "foot_patrols_map": "foot_patrol_coverage_map",
    "vehicle_patrols_map": "vehicle_patrol_coverage_map",
    "motorbike_patrols_map": "motorbike_patrol_coverage_map",
    "patrols_coverage_map": "patrol_coverage_map",
    # Livestock
    "boma_movement_ecomap": "mobile_boma_map",
    "livestock_predation_events_ecomap": "livestock_predation_map",
    "non_compliant_grazing_ecomap": "illegal_grazing_map",
    # Wildlife
    "wildlife_incident_events_ecomap": "wildlife_incidents_map",
    "elephant_events_distribution": "elephant_herd_size_chart",
    "elephant_sighting_ecomap": "elephant_herd_size_map",
    "elephant_herd_types_ecomap": "elephant_herd_type_map",
    "buffalo_events_distribution": "buffalo_herd_size_chart",
    "buffalo_sightings_ecomap": "buffalo_herd_size_map",
    "buffalo_herd_types_ecomap": "buffalo_herd_type_map",
    "rhino_events_sightings": "rhino_sightings_map",
    "lion_sightings_ecomap": "lion_sightings_map",
    "leopard_sightings_ecomap": "leopard_sightings_map",
    "cheetah_sightings_ecomap": "cheetah_sightings_map",
    "giraffe_events_sightings": "giraffe_sightings_map",
    "hartebeest_events_sightings": "hartebeest_sightings_map",
}

# Template table loop -> (CSV file name, {CSV column: field the template's rows read}).
TABLES: dict[str, tuple[str, dict[str, str]]] = {
    "patrol_efforts": (
        "patrol_effort_by_ranger",
        {
            "Ranger": "participants",
            "Patrols": "number_of_patrols",
            "Distance (km)": "distance_km",
            "Time on Patrol (h)": "duration_hours",
        },
    ),
    "patrol_coverage": (
        "patrol_coverage_by_conservancy",
        {"Conservancy": "conservancy_name", "Patrolled (%)": "occupancy_percentage"},
    ),
    "patrol_purpose": (
        "patrols_by_purpose",
        {"Patrol Purpose": "patrol_purpose", "Patrols": "number_of_patrols"},
    ),
    "zone_stats": (
        "cattle_counts",
        {"Date": "date", "Zone 1": "zone_1", "Zone 2/3": "zone_2_3", "Zone 4": "zone_4", "Total": "total"},
    ),
    "livestock_predation_events": (
        "livestock_predation_events",
        {
            "Date": "date",
            "Livestock Species": "livestock_species",
            "Suspected Predator": "suspected_predator",
            "Livestock Affected": "total_livestock_affected",
        },
    ),
    "wildlife_incidents_summary": (
        "wildlife_incidents_per_type",
        {"Incident": "event_type", "Incidents": "records"},
    ),
    "individual_cheetah_summary": (
        "cheetah_sightings_per_individual",
        {"Individual": "individuals", "Sightings": "observations"},
    ),
    "balloon_observations": (
        "balloon_landings",
        {
            "Date": "date",
            "Balloon company": "balloon_company",
            "Clients staying at": "where_are_clients_staying",
            "Passengers": "no_of_passengers",
        },
    ),
    "airstrip_observations": (
        "airstrip_client_totals",
        {"Camp or lodge": "camp_lodge", "Arrivals": "arrival", "Departures": "departure"},
    ),
    "airstrip_maintenance_observations": (
        "airstrip_maintenance_log",
        {"Date": "date", "Maintenance type": "activity"},
    ),
}

# Patrol transports as the transport table names them -> the template's placeholder prefix.
TRANSPORTS = {"Foot": "foot", "Vehicle": "vehicle", "Motorbike": "motor"}

IMAGE_WIDTH_CM = 14.27
# 300 dpi at the template's picture width. The maps are saved much larger (about 4 MB each);
# at full size the report came to some 80 MB.
IMAGE_MAX_PX = 1700
# Satellite maps compress far better as JPEG; charts stay PNG for crisp lines and text.
PNG_MAX_BYTES = 400_000
_HASH_PREFIX = re.compile(r"^[0-9a-f]{7}_")


def _drop_skipped(value: Any) -> Any:
    """Keep the files that were made: an output skipped for lack of data is left out."""
    if isinstance(value, SkipSentinel):
        return []
    if isinstance(value, list):
        return [_drop_skipped(v) if isinstance(v, list) else v for v in value if not isinstance(v, SkipSentinel)]
    return value


def _flatten(files: Iterable[Any]) -> list[str]:
    out: list[str] = []
    for f in files:
        if isinstance(f, (list, tuple)):
            out.extend(_flatten(f))
        elif f:
            out.append(str(f))
    return out


def _stem(path: str) -> str:
    # GCS read paths are percent-encoded URLs; the name is matched decoded.
    return _HASH_PREFIX.sub("", Path(unquote(remove_file_scheme(path))).stem)


# Saved files are read with ext-custom's storage helpers, never a plain https download: on
# ecoscope-web the results bucket is private, so its https://storage.googleapis.com/... read
# paths only open through the authenticated GCS client (an anonymous request gets an
# AccessDenied page back, not the file).


def _fit_image(path: str, out_dir: Path) -> str:
    """A copy of a picture sized for the page: at most IMAGE_MAX_PX wide, PNG or JPEG."""
    from PIL import Image

    with Image.open(io.BytesIO(read_bytes(path))) as src:
        im = src.convert("RGBA")
    if im.width > IMAGE_MAX_PX:
        im = im.resize((IMAGE_MAX_PX, round(im.height * IMAGE_MAX_PX / im.width)), Image.LANCZOS)
    out = out_dir / f"{_stem(path)}.png"
    im.save(out, optimize=True)
    if out.stat().st_size <= PNG_MAX_BYTES:
        return str(out)
    jpg = out.with_suffix(".jpg")
    flat = Image.new("RGB", im.size, "white")
    flat.paste(im, mask=im.getchannel("A"))
    flat.save(jpg, quality=85, optimize=True)
    out.unlink()
    return str(jpg)


def _read_csv(csvs: dict[str, str], stem: str) -> pd.DataFrame | None:
    if stem not in csvs:
        return None
    try:
        return pd.read_csv(io.BytesIO(read_bytes(csvs[stem])))
    except Exception as e:  # an unreadable table leaves its part of the report empty
        print(f"Warning: could not read {stem}.csv: {e}")
        return None


def _cell(value: Any) -> Any:
    """A table cell for Word: blank stays blank, whole numbers lose their '.0'."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return ""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _rows(df: pd.DataFrame | None, columns: dict[str, str]) -> list[dict[str, Any]]:
    if df is None or df.empty:
        return []
    df = df.rename(columns=columns)
    return [{k: _cell(v) for k, v in row.items()} for row in df.to_dict(orient="records")]


def _total(df: pd.DataFrame | None, column: str) -> int:
    if df is None or column not in df.columns:
        return 0
    return int(pd.to_numeric(df[column], errors="coerce").fillna(0).sum())


def _top(df: pd.DataFrame | None, name_col: str, count_col: str = "Sightings", n: int = 3) -> str:
    """The n most often seen, by name on ties, leaving out Unknown."""
    if df is None or name_col not in df.columns or count_col not in df.columns:
        return "N/A"
    known = df[df[name_col].notna() & (df[name_col].astype(str) != "Unknown")]
    known = known.assign(_n=pd.to_numeric(known[count_col], errors="coerce").fillna(0))
    top = known.sort_values(["_n", name_col], ascending=[False, True]).head(n)[name_col].astype(str).tolist()
    return ", ".join(top) if top else "N/A"


def _named(df: pd.DataFrame | None, name_col: str) -> int:
    if df is None or name_col not in df.columns:
        return 0
    names = df[name_col].dropna().astype(str)
    return int((names != "Unknown").sum())


def _time_range_text(time_range: TimeRange | None) -> tuple[str, str]:
    """The period for the cover ("01 Jul 2026 to 30 Sep 2026") and a short form for headers."""
    if time_range is None:
        return "", ""
    return (
        f"{time_range.since.strftime('%d %b %Y')} to {time_range.until.strftime('%d %b %Y')}",
        f"{time_range.since.date()} - {time_range.until.date()}",
    )


def build_report_context(csvs: dict[str, str]) -> dict[str, Any]:
    """The template's text and table values, from the report's CSVs (keyed by file name)."""
    ctx: dict[str, Any] = {}
    for loop, (stem, columns) in TABLES.items():
        ctx[loop] = _rows(_read_csv(csvs, stem), columns)
    ctx["airline_complaint_observations"] = []  # no MNC workflow records airline complaints

    ctx["total_events"] = _total(_read_csv(csvs, "events_per_day"), "Events")

    transport = _read_csv(csvs, "patrol_effort_by_transport")
    for label, prefix in TRANSPORTS.items():
        patrols = hours = distance = 0.0
        if transport is not None and "Transport Type" in transport.columns:
            row = transport[transport["Transport Type"] == label]
            if not row.empty:
                patrols = float(pd.to_numeric(row["Patrols"], errors="coerce").fillna(0).iloc[0])
                hours = float(pd.to_numeric(row["Time on Patrol (h)"], errors="coerce").fillna(0).iloc[0])
                distance = float(pd.to_numeric(row["Distance (km)"], errors="coerce").fillna(0).iloc[0])
        ctx[f"no_of_{prefix}_patrols"] = int(patrols)
        ctx[f"total_{prefix}_patrol_hours"] = round(hours, 1)
        ctx[f"total_{prefix}_patrol_distance"] = round(distance, 1)
        ctx[f"average_{prefix}_patrol_speed"] = round(distance / hours, 1) if hours else 0.0

    ctx["mara_conservancy_percentage"] = 0.0
    coverage = _read_csv(csvs, "patrol_coverage_by_conservancy")
    if coverage is not None and {"Conservancy", "Patrolled (%)"} <= set(coverage.columns):
        row = coverage[coverage["Conservancy"] == "Mara North Conservancy"]
        if not row.empty:
            ctx["mara_conservancy_percentage"] = round(float(row["Patrolled (%)"].iloc[0]), 1)

    ctx["no_of_boma_movements"] = _total(_read_csv(csvs, "mobile_boma_movements_per_day"), "Boma Movements")
    ctx["no_of_cow_events"] = len(ctx["zone_stats"])
    ctx["total_livestock_predation_events"] = len(ctx["livestock_predation_events"])
    ctx["total_wildlife_incidents"] = _total(_read_csv(csvs, "wildlife_incidents_per_type"), "Incidents")

    ctx["no_of_elephant_events"] = _total(_read_csv(csvs, "elephant_sightings_per_herd_type"), "Sightings")
    ctx["no_of_buffalo_sightings"] = _total(_read_csv(csvs, "buffalo_sightings_per_herd_type"), "Sightings")
    ctx["no_of_rhino_events"] = _total(_read_csv(csvs, "rhino_sightings_per_day"), "Sightings")

    lion = _read_csv(csvs, "lion_sightings_per_pride")
    ctx["no_of_lion_events"] = _total(lion, "Sightings")
    ctx["common_lion_prides"] = _top(lion, "Pride")

    leopard = _read_csv(csvs, "leopard_sightings_per_individual")
    ctx["no_of_leopard_sightings"] = _total(leopard, "Sightings")
    ctx["common_leopard_individuals"] = _top(leopard, "Individual")

    cheetah = _read_csv(csvs, "cheetah_sightings_per_individual")
    ctx["no_of_cheetah_events"] = _total(cheetah, "Sightings")
    ctx["common_cheetah_individuals"] = _top(cheetah, "Individual")
    ctx["no_of_cheetahs"] = _named(cheetah, "Individual")
    # The template's column is "# Observations (%)": the sightings and their share of all of them.
    total = ctx["no_of_cheetah_events"]
    for row in ctx["individual_cheetah_summary"]:
        n = row.get("observations")
        if isinstance(n, (int, float)) and total:
            row["observations"] = f"{int(n)} ({n / total:.0%})"
    return ctx


@register()
def generate_mnc_report(
    template_path: Annotated[
        str,
        Field(description="The Word template, e.g. from load_mnc_file('mara_north_event_template.docx')."),
    ],
    files: Annotated[
        list,
        Field(description="The report's saved CSVs and PNGs; outputs skipped for lack of data are left out."),
        SkippedDependencyFallback(_drop_skipped),
    ],
    root_path: Annotated[str, Field(description="Results folder to save the Word document in.")],
    time_range: Annotated[TimeRange | None, Field(description="The report's time range.")] = None,
    generated_by: Annotated[str, Field(description="Shown as 'Generated by' on the cover.")] = "Ecoscope",
    filename: Annotated[str, Field(description="File name of the Word document.")] = "mnc_overall_report.docx",
) -> Annotated[str, Field(description="Path of the saved Word document.")]:
    """Fill the MNC overall report template with the report's tables and images.

    Every file is looked up by name (``patrol_effort_by_ranger.csv``,
    ``lion_sightings_map.png``, ...). A missing file leaves its picture out, its table empty
    and its numbers at 0, so a quiet month still gives a report.
    """
    from docx.shared import Cm
    from docxtpl import DocxTemplate, InlineImage

    paths = _flatten(files)
    csvs = {_stem(p): p for p in paths if p.lower().endswith(".csv")}
    pngs = {_stem(p): p for p in paths if p.lower().endswith(".png")}

    tpl = DocxTemplate(as_readable(template_path))
    ctx = build_report_context(csvs)
    with tempfile.TemporaryDirectory() as tmp:
        for placeholder, stem in IMAGES.items():
            # Width only, so maps and charts keep their shape.
            ctx[placeholder] = (
                InlineImage(tpl, _fit_image(pngs[stem], Path(tmp)), width=Cm(IMAGE_WIDTH_CM)) if stem in pngs else ""
            )

        ctx["er_user"] = generated_by
        ctx["time_range"], ctx["time_period"] = _time_range_text(time_range)
        ctx["generated_on"] = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M")

        tpl.render(ctx)
        out = Path(tmp) / filename
        tpl.save(out)
        data = out.read_bytes()
    return _persist_bytes(data, root_path, filename)


__all__ = ["IMAGES", "TABLES", "build_report_context", "generate_mnc_report"]
