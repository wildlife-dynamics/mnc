from unittest.mock import patch

import pytest

from ecoscope_workflows_ext_mnc.tasks.io import _choices
from ecoscope_workflows_ext_mnc.tasks.io._choices import get_choice_names


class FakeApi:
    """Answers the choices endpoint like EarthRanger: pages of results, one list failing."""

    def __init__(self):
        self.calls = []

    def _get(self, path, params):
        self.calls.append((path, dict(params)))
        field, page = params["field"], params["page"]
        if field == "broken":
            raise RuntimeError("403")
        if field == "Employee_list":
            pages = {
                1: {"next": "page2", "results": [{"value": "ranger_a", "display": "Ranger A", "is_active": True}]},
                2: {"next": None, "results": [{"value": "ranger_b", "display": "Ranger B", "is_active": False}]},
            }
            return pages[page]
        return {"next": None, "results": [{"value": "night", "display": "Night"}, {"value": None, "display": "x"}]}


class FakeBackends:
    def __init__(self, api):
        self.api = api


@pytest.fixture
def api():
    fake = FakeApi()
    with patch.object(_choices, "as_backends", lambda client: FakeBackends(fake)):
        yield fake


def test_reads_every_page_including_inactive_choices(api, capsys):
    out = get_choice_names(client=object(), choice_fields=["Employee_list", "patrol_purpose", "broken"])
    assert out.to_dict("records") == [
        {"field": "Employee_list", "value": "ranger_a", "display": "Ranger A"},
        {"field": "Employee_list", "value": "ranger_b", "display": "Ranger B"},
        {"field": "patrol_purpose", "value": "night", "display": "Night"},
    ]
    assert all(params["include_inactive"] == "true" for _, params in api.calls)
    assert "broken" in capsys.readouterr().out


def test_no_lists_gives_empty_frame_with_columns(api):
    out = get_choice_names(client=object(), choice_fields=[])
    assert out.empty
    assert list(out.columns) == ["field", "value", "display"]
