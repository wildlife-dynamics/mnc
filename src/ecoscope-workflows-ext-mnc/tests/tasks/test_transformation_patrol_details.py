import json

import pandas as pd
import pytest

from ecoscope_workflows_ext_mnc.tasks.transformation import get_patrol_details
from ecoscope_workflows_ext_mnc.tasks.transformation._patrol_details import readable_code


def _legs(rows):
    return pd.DataFrame(rows, columns=["patrol_id", "segment_start", "patrol_segment_details"])


def _events(rows):
    return pd.DataFrame(rows, columns=["id", "time", "event_type", "event_details", "patrols"])


OLD_FORM = {
    "participants": ["eric_sairowua", "james_liaram"],
    "patrol_purpose": "cattle_monitoring",
    "transport_type": "foot",
}
NEW_FORM = {
    "patrolinfomation_participants": ["ololoigero_fred"],
    "patrolinfomation_patrolpurpose": "routine",
    "patrolinfomation_transporttype": "motorbike",
}
RECORD = {"participants": ["isaac_narok"], "patrol_purpose": "night", "transport_type": "vehicle"}


def test_reads_both_form_schemas():
    events = _events(
        [
            ("e1", "2026-03-01T06:00:00Z", "patrol_information", OLD_FORM, ["p1"]),
            ("e2", "2026-11-01T06:00:00Z", "patrol_info", NEW_FORM, ["p2"]),
            ("e3", "2026-11-01T07:00:00Z", "illegal_grazing_rep", {"transport_type": "foot"}, ["p3"]),
        ]
    )
    out = get_patrol_details(patrol_legs=_legs([]), events=events).set_index("patrol_id")
    assert sorted(out.index) == ["p1", "p2"]
    assert out.loc["p1", "transport_type"] == "Foot"
    assert out.loc["p1", "patrol_purpose"] == "Cattle Monitoring"
    assert out.loc["p1", "participants"] == ["Eric Sairowua", "James Liaram"]
    assert out.loc["p2", "transport_type"] == "Motorbike"
    assert out.loc["p2", "participants"] == ["Ololoigero Fred"]
    assert out.loc["p2", "details_source"] == "Patrol info form"


def test_reads_patrol_record_details_stored_as_json():
    legs = _legs([("p9", "2026-12-20T05:00:00Z", json.dumps(RECORD))])
    out = get_patrol_details(patrol_legs=legs, events=_events([]))
    row = out.iloc[0]
    assert (row["patrol_id"], row["transport_type"], row["patrol_purpose"]) == ("p9", "Vehicle", "Night")
    assert row["participants"] == ["Isaac Narok"]
    assert row["details_source"] == "Patrol record"


def test_record_first_then_earliest_form_and_participants_from_all():
    legs = _legs([("p1", "2026-12-01T05:00:00Z", {"transport_type": "vehicle", "participants": ["a_one"]})])
    events = _events(
        [
            (
                "late",
                "2026-12-03T06:00:00Z",
                "patrol_info",
                {**NEW_FORM, "patrolinfomation_participants": ["c_three"]},
                ["p1"],
            ),
            (
                "early",
                "2026-12-02T06:00:00Z",
                "patrol_information",
                {**OLD_FORM, "participants": ["b_two", "a_one"]},
                ["p1"],
            ),
        ]
    )
    row = get_patrol_details(patrol_legs=legs, events=events).iloc[0]
    assert row["transport_type"] == "Vehicle"  # the record wins
    assert row["patrol_purpose"] == "Cattle Monitoring"  # missing on the record: earliest form
    assert row["participants"] == ["A One", "B Two", "C Three"]
    assert row["details_source"] == "Patrol record + Patrol info form"


def test_form_linked_to_two_patrols_counts_for_both():
    events = _events([("e1", "2026-05-01T06:00:00Z", "patrol_info", NEW_FORM, ["p1", "p2"])])
    out = get_patrol_details(patrol_legs=_legs([]), events=events)
    assert sorted(out["patrol_id"]) == ["p1", "p2"]


def test_patrols_without_details_are_left_out_and_codes_can_be_kept():
    legs = _legs([("p1", "2026-12-01T05:00:00Z", "{}"), ("p2", "2026-12-01T05:00:00Z", json.dumps(RECORD))])
    events = _events([("e1", "2026-05-01T06:00:00Z", "patrol_info", {}, ["p3"])])
    out = get_patrol_details(patrol_legs=legs, events=events, readable_codes=False)
    assert list(out["patrol_id"]) == ["p2"]
    assert out.iloc[0]["transport_type"] == "vehicle"


def test_empty_inputs_give_empty_frame_with_columns():
    out = get_patrol_details(patrol_legs=pd.DataFrame(), events=pd.DataFrame())
    assert out.empty
    assert list(out.columns) == ["patrol_id", "transport_type", "patrol_purpose", "participants", "details_source"]


@pytest.mark.parametrize(
    "code, label",
    [("compensation_incident_verification", "Compensation Incident Verification"), ("foot", "Foot"), ("", "")],
)
def test_readable_code(code, label):
    assert readable_code(code) == label


def test_validates_as_a_task():
    from wt_task import task

    events = _events([("e1", "2026-05-01T06:00:00Z", "patrol_info", NEW_FORM, ["p1"])])
    out = task(get_patrol_details).validate().call(patrol_legs=_legs([]), events=events)
    assert list(out["patrol_id"]) == ["p1"]


CHOICES = pd.DataFrame(
    [
        ("patrol_transport", "vehicle", "Vehicle"),
        ("patrol_purpose", "night", "Night"),
        ("patrol_purpose", "human_wildlife_conflict_response", "HWC response"),
        ("patrol_purpose", "cattle_monitoring", "Cattle monitoring"),
        ("Employee_list", "kipingot_korio", "Kimingot Korio"),
        ("Employee_list", "Ranger_B", "Ranger Bee"),
        ("Employee_list", "ranger_b_old", "Ranger Bee"),
    ],
    columns=["field", "value", "display"],
)


def test_choice_names_name_codes_from_record_and_forms_alike():
    legs = _legs(
        [
            (
                "p1",
                "2026-12-01T05:00:00Z",
                {"transport_type": "vehicle", "patrol_purpose": "night", "participants": ["kipingot_korio"]},
            )
        ]
    )
    form = {
        "patrolinfomation_participants": ["kipingot_korio", "ranger_b"],
        "patrolinfomation_patrolpurpose": "human_wildlife_conflict_response",
        "patrolinfomation_transporttype": "vehicle",
    }
    events = _events([("e1", "2026-11-01T06:00:00Z", "patrol_info", form, ["p2"])])
    out = get_patrol_details(patrol_legs=legs, events=events, choice_names=CHOICES).set_index("patrol_id")
    assert out.loc["p1", "participants"] == ["Kimingot Korio"]
    assert out.loc["p2", "participants"] == ["Kimingot Korio", "Ranger Bee"]  # matched ignoring case
    assert out.loc["p2", "patrol_purpose"] == "HWC response"
    assert out.loc["p1", "transport_type"] == "Vehicle"


def test_codes_no_list_names_fall_back_and_same_name_is_listed_once():
    form = {"participants": ["ranger_b_old", "Ranger_B", "new_person"], "patrol_purpose": "snare_sweep"}
    events = _events([("e1", "2026-03-01T06:00:00Z", "patrol_information", form, ["p1"])])
    row = get_patrol_details(patrol_legs=_legs([]), events=events, choice_names=CHOICES).iloc[0]
    assert row["participants"] == ["Ranger Bee", "New Person"]
    assert row["patrol_purpose"] == "Snare Sweep"
    kept = get_patrol_details(patrol_legs=_legs([]), events=events, choice_names=CHOICES, readable_codes=False).iloc[0]
    assert kept["patrol_purpose"] == "snare_sweep"


def test_choice_names_validate_as_a_task():
    from wt_task import task

    events = _events(
        [("e1", "2026-05-01T06:00:00Z", "patrol_info", {"patrolinfomation_patrolpurpose": "night"}, ["p1"])]
    )
    out = task(get_patrol_details).validate().call(patrol_legs=_legs([]), events=events, choice_names=CHOICES)
    assert out.iloc[0]["patrol_purpose"] == "Night"
