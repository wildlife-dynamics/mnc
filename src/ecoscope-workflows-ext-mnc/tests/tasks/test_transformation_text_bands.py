import pandas as pd

from ecoscope_workflows_ext_mnc.tasks.transformation import combine_columns_as_text, label_value_bands

BANDS = [
    {"label": "1", "min": 1, "max": 1},
    {"label": "2–5", "min": 2, "max": 5},
    {"label": "6+", "min": 6},
]


class TestLabelValueBands:
    def test_labels_each_band_inclusive(self):
        df = pd.DataFrame({"n": [1, 2, 5, 6, 400]})
        out = label_value_bands(df, column="n", bands=BANDS, output_column="band")
        assert out["band"].tolist() == ["1", "2–5", "2–5", "6+", "6+"]

    def test_outside_and_non_numbers_left_blank(self):
        df = pd.DataFrame({"n": [0, "abc", None, "3"]})
        out = label_value_bands(df, column="n", bands=BANDS, output_column="band")
        assert out["band"].isna().tolist() == [True, True, True, False]
        assert out.loc[3, "band"] == "2–5"

    def test_first_matching_band_wins_and_input_untouched(self):
        df = pd.DataFrame({"n": [3]})
        bands = [{"label": "low", "min": 0, "max": 3}, {"label": "also", "min": 3, "max": 9}]
        out = label_value_bands(df, column="n", bands=bands, output_column="band")
        assert out["band"].tolist() == ["low"]
        assert "band" not in df.columns


class TestCombineColumnsAsText:
    def test_joins_filled_values_with_names(self):
        df = pd.DataFrame({"Cause": ["Arson", None], "Status": ["Active", "Set"], "Number": [None, 3.0]})
        out = combine_columns_as_text(df, columns=["Cause", "Status", "Number", "Missing"], output_column="Details")
        assert out["Details"].tolist() == ["Cause: Arson; Status: Active", "Status: Set; Number: 3"]

    def test_without_names_and_cut_to_length(self):
        df = pd.DataFrame({"Comments": ["  a  long\ncomment here  "], "Empty": [""]})
        out = combine_columns_as_text(
            df, columns=["Comments", "Empty"], output_column="d", include_column_names=False, max_length=8
        )
        assert out["d"].tolist() == ["a long…"]

    def test_empty_table_and_no_columns(self):
        empty = combine_columns_as_text(pd.DataFrame({"a": []}), columns=["a"], output_column="d")
        assert "d" in empty.columns and empty.empty
        none = combine_columns_as_text(pd.DataFrame({"a": [1]}), columns=["b"], output_column="d")
        assert none["d"].tolist() == [""]
