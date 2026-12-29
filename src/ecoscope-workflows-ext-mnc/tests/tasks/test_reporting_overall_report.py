"""generate_mnc_report fills the packaged Word template from the overall report's files."""

import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
from docx import Document
from PIL import Image
from wt_task import task
from wt_task.skip import SkipSentinel

from ecoscope_workflows_ext_mnc.tasks.io import load_mnc_file
from ecoscope_workflows_ext_mnc.tasks.reporting._overall_report import (
    IMAGES,
    TABLES,
    IMAGE_MAX_PX,
    _drop_skipped,
    _fit_image,
    build_report_context,
    generate_mnc_report,
)

TEMPLATE = "mara_north_event_template.docx"

# Made-up outputs, shaped like the overall report's CSVs.
CSVS = {
    "events_per_day": pd.DataFrame({"Date": ["2026-07-01", "2026-07-02"], "Events": [40, 2]}),
    "patrol_effort_by_transport": pd.DataFrame(
        {
            "Transport Type": ["Foot", "Motorbike", "Vehicle"],
            "Patrols": [10, 4, 6],
            "Distance (km)": [50.0, 120.0, 300.0],
            "Time on Patrol (h)": [20.0, 6.0, 15.0],
        }
    ),
    "patrol_effort_by_ranger": pd.DataFrame(
        {"Ranger": ["Ranger A"], "Patrols": [3], "Distance (km)": [12.5], "Time on Patrol (h)": [4.0]}
    ),
    "patrol_coverage_by_conservancy": pd.DataFrame(
        {
            "Conservancy": ["Lemek", "Mara North Conservancy"],
            "Area (km²)": [57.9, 350.9],
            "Patrolled Area (km²)": [9.6, 231.3],
            "Patrolled (%)": [16.49, 65.93],
        }
    ),
    "patrols_by_purpose": pd.DataFrame({"Patrol Purpose": ["Night", "Routine"], "Patrols": [5, 15]}),
    "cattle_counts": pd.DataFrame(
        {"Date": ["2026-07-03"], "Zone 1": [120], "Zone 2/3": [None], "Zone 4": [80], "Total": [200]}
    ),
    "mobile_boma_movements_per_day": pd.DataFrame({"Date": ["2026-07-04"], "Boma Movements": [3]}),
    "livestock_predation_events": pd.DataFrame(
        {
            "Date": ["2026-07-05", "2026-07-06"],
            "Livestock Species": ["Cattle", "Goat"],
            "Suspected Predator": ["Lion", "Hyena"],
            "Livestock Affected": [1, 4],
        }
    ),
    "wildlife_incidents_per_type": pd.DataFrame({"Incident": ["Fire", "Snare"], "Incidents": [2, 7]}),
    "elephant_sightings_per_herd_type": pd.DataFrame(
        {"Herd Type": ["Bachelor", "Mixed"], "Sightings": [4, 6], "Average Herd Size": [3.0, 12.5]}
    ),
    "buffalo_sightings_per_herd_type": pd.DataFrame(
        {"Herd Type": ["Mixed"], "Sightings": [9], "Average Herd Size": [140.0]}
    ),
    "lion_sightings_per_pride": pd.DataFrame(
        {
            "Pride": ["Pride A", "Pride B", "Pride C", "Pride D", "Unknown"],
            "Sightings": [5, 9, 9, 1, 30],
            "Average Group Size": [4.0, 5.0, 6.0, 2.0, 3.0],
        }
    ),
    "leopard_sightings_per_individual": pd.DataFrame(
        {"Individual": ["Asha"], "Sightings": [3], "Average Group Size": [1.0]}
    ),
    "cheetah_sightings_per_individual": pd.DataFrame(
        {"Individual": ["Jabari", "Unknown", "Zuri"], "Sightings": [2, 1, 4], "Average Group Size": [1.0, 2.0, 1.0]}
    ),
    "balloon_landings": pd.DataFrame(
        {
            "Date": ["2026-07-07"],
            "Balloon company": ["Sky Co"],
            "Clients staying at": [None],
            "Passengers": [12],
        }
    ),
    "airstrip_client_totals": pd.DataFrame(
        {"Camp or lodge": ["Camp A", "Total"], "Arrivals": [3, 3], "Departures": [2, 2], "Total": [5, 5]}
    ),
    "airstrip_maintenance_log": pd.DataFrame({"Date": ["2026-07-08"], "Maintenance type": ["Grading"]}),
}

TIME_RANGE_KWARGS = dict(
    since=datetime(2026, 7, 1, tzinfo=timezone.utc),
    until=datetime(2026, 9, 30, tzinfo=timezone.utc),
    timezone={"label": "UTC", "tzCode": "UTC", "name": "UTC", "utc": "+00:00"},
)


def _template_images() -> int:
    """Pictures the template has of its own (the logo)."""
    return len(Document(load_mnc_file(TEMPLATE)).inline_shapes)


@pytest.fixture
def outputs(tmp_path) -> list[str]:
    """The made-up CSVs, plus a small PNG for every image in the template."""
    paths = []
    for stem, df in CSVS.items():
        p = tmp_path / f"{stem}.csv"
        df.to_csv(p, index=False)
        paths.append(str(p))
    for stem in IMAGES.values():
        p = tmp_path / f"{stem}.png"
        Image.new("RGB", (160, 90), "steelblue").save(p)
        paths.append(str(p))
    return paths


def _text(path: str) -> str:
    """All of the document's text, text boxes (the cover) included."""
    body = Document(path).element.body
    return "\n".join(t.text or "" for t in body.iter("{http://schemas.openxmlformats.org/wordprocessingml/2006/main}t"))


def test_template_ships_with_ext_mnc():
    path = Path(load_mnc_file(TEMPLATE))
    assert path.suffix == ".docx"
    assert path.stat().st_size > 100_000


def test_context_maps_new_tables_onto_template_fields(outputs):
    csvs = {Path(p).stem: p for p in outputs if p.endswith(".csv")}
    ctx = build_report_context(csvs)

    assert ctx["total_events"] == 42
    assert (ctx["no_of_foot_patrols"], ctx["total_foot_patrol_distance"], ctx["total_foot_patrol_hours"]) == (
        10,
        50.0,
        20.0,
    )
    assert ctx["average_foot_patrol_speed"] == 2.5  # 50 km over 20 h, not a sum of speeds
    assert ctx["no_of_motor_patrols"] == 4
    assert ctx["mara_conservancy_percentage"] == 65.9
    assert ctx["patrol_efforts"] == [
        {"participants": "Ranger A", "number_of_patrols": 3, "distance_km": 12.5, "duration_hours": 4}
    ]
    assert ctx["zone_stats"][0]["zone_2_3"] == ""  # an empty zone stays blank, not 0
    assert ctx["no_of_cow_events"] == 1
    assert ctx["total_livestock_predation_events"] == 2
    assert ctx["no_of_boma_movements"] == 3
    assert ctx["total_wildlife_incidents"] == 9
    assert ctx["wildlife_incidents_summary"][1] == {"event_type": "Snare", "records": 7}
    assert (ctx["no_of_elephant_events"], ctx["no_of_buffalo_sightings"], ctx["no_of_rhino_events"]) == (10, 9, 0)
    # Unknown is left out of the most-seen lists; ties go by name.
    assert ctx["common_lion_prides"] == "Pride B, Pride C, Pride A"
    assert ctx["no_of_lion_events"] == 54
    assert ctx["common_cheetah_individuals"] == "Zuri, Jabari"
    assert ctx["no_of_cheetahs"] == 2
    # "# Observations (%)": sightings and their share of all cheetah sightings (7).
    assert [r["observations"] for r in ctx["individual_cheetah_summary"]] == ["2 (29%)", "1 (14%)", "4 (57%)"]
    assert ctx["balloon_observations"][0]["where_are_clients_staying"] == ""
    assert ctx["airstrip_observations"][-1]["camp_lodge"] == "Total"
    assert ctx["airline_complaint_observations"] == []


def test_missing_tables_give_empty_tables_and_zeros():
    ctx = build_report_context({})
    for loop in TABLES:
        assert ctx[loop] == []
    assert ctx["total_events"] == 0
    assert ctx["common_lion_prides"] == "N/A"
    assert ctx["average_vehicle_patrol_speed"] == 0.0


def test_skipped_outputs_are_dropped():
    skip = SkipSentinel()
    assert _drop_skipped(skip) == []
    assert _drop_skipped(["a.csv", skip, ["b.png", skip]]) == ["a.csv", ["b.png"]]


def test_pictures_are_sized_for_the_page(tmp_path):
    # A big, noisy picture (like a satellite map) is shrunk and saved as JPEG ...
    out = tmp_path / "out"
    out.mkdir()
    noisy = tmp_path / "map.png"
    Image.effect_noise((3000, 2000), 80).convert("RGBA").save(noisy)
    fitted = Path(_fit_image(str(noisy), out))
    assert fitted.suffix == ".jpg"
    with Image.open(fitted) as im:
        assert im.size == (IMAGE_MAX_PX, round(2000 * IMAGE_MAX_PX / 3000))
    # ... while a small, flat chart keeps its size and stays PNG.
    chart = tmp_path / "chart.png"
    Image.new("RGB", (800, 400), "white").save(chart)
    fitted = Path(_fit_image(str(chart), out))
    assert fitted.suffix == ".png"
    with Image.open(fitted) as im:
        assert im.size == (800, 400)


def test_report_renders_from_the_packaged_template(outputs, tmp_path):
    from ecoscope.platform.tasks.filter._filter import TimeRange

    out_dir = tmp_path / "results"
    out_dir.mkdir()
    path = (
        task(generate_mnc_report)
        .validate()
        .call(
            template_path=load_mnc_file(TEMPLATE),
            files=[outputs[:5], *outputs[5:], SkipSentinel()],
            root_path=out_dir.as_uri(),
            time_range=TimeRange(**TIME_RANGE_KWARGS),
            generated_by="Test",
            filename="report.docx",
        )
    )
    assert Path(path) == out_dir / "report.docx"

    text = _text(path)
    assert not re.search(r"\{\{|\{%", text), "a placeholder was left unfilled"
    assert "01 Jul 2026 to 30 Sep 2026" in text
    assert "Pride B, Pride C, Pride A" in text
    assert "Ranger A" in text and "Camp A" in text and "Grading" in text
    assert "65.9" in text

    doc = Document(path)
    assert len(doc.inline_shapes) == _template_images() + len(IMAGES)


def test_report_renders_with_nothing_but_the_template(tmp_path):
    path = (
        task(generate_mnc_report)
        .validate()
        .call(template_path=load_mnc_file(TEMPLATE), files=[], root_path=tmp_path.as_uri())
    )
    text = _text(path)
    assert not re.search(r"\{\{|\{%", text)
    assert len(Document(path).inline_shapes) == _template_images()


def test_report_reads_saved_files_from_cloud_storage(outputs, tmp_path, monkeypatch):
    """On ecoscope-web every saved file comes back as a private-bucket GCS read path.

    Those only open through the authenticated GCS client (ext-custom's storage helpers);
    an anonymous https download returns an AccessDenied page, not the file. Here the
    bucket is a local folder behind the same helpers, and any plain download fails.
    """
    import ecoscope.io
    from ecoscope_workflows_ext_custom.tasks.io import _storage

    bucket = tmp_path / "bucket"
    urls = []
    for p in map(Path, outputs):
        key = f"run-1/{p.name}"
        (bucket / key).parent.mkdir(parents=True, exist_ok=True)
        (bucket / key).write_bytes(p.read_bytes())
        urls.append(f"https://storage.googleapis.com/results/{key}")

    monkeypatch.setattr(_storage, "_gs_path", lambda uri: bucket / uri.removeprefix("gs://results/"))

    def no_anonymous_download(*args, **kwargs):
        raise AssertionError("saved files must be read through the GCS client")

    monkeypatch.setattr(ecoscope.io, "download_file", no_anonymous_download)

    out_dir = tmp_path / "results"
    out_dir.mkdir()
    path = (
        task(generate_mnc_report)
        .validate()
        .call(template_path=load_mnc_file(TEMPLATE), files=urls, root_path=out_dir.as_uri())
    )
    text = _text(path)
    assert "Pride B, Pride C, Pride A" in text and "Ranger A" in text and "65.9" in text
    assert len(Document(path).inline_shapes) == _template_images() + len(IMAGES)
