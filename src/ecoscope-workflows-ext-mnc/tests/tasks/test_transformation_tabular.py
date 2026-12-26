import pandas as pd

from ecoscope_workflows_ext_mnc.tasks.transformation._tabular import remove_brackets_from_column


class TestRemoveBracketsFromColumn:
    """Test cases for remove_brackets_from_column."""

    def test_extracts_first_element_of_list(self):
        df = pd.DataFrame({"tags": [["a", "b"], ["c"], "not_a_list"]})
        result = remove_brackets_from_column(df, columns=["tags"])
        assert result["tags"].tolist() == ["a", "c", "not_a_list"]

    def test_empty_list_becomes_none(self):
        df = pd.DataFrame({"tags": [[], ["x"]]})
        result = remove_brackets_from_column(df, columns=["tags"])
        assert result["tags"].tolist() == [None, "x"]

    def test_accepts_single_column_as_string(self):
        df = pd.DataFrame({"tags": [["a"], ["b"]]})
        result = remove_brackets_from_column(df, columns="tags")
        assert result["tags"].tolist() == ["a", "b"]

    def test_multiple_columns(self):
        df = pd.DataFrame({"a": [["x"]], "b": [["y", "z"]]})
        result = remove_brackets_from_column(df, columns=["a", "b"])
        assert result["a"].tolist() == ["x"]
        assert result["b"].tolist() == ["y"]

    def test_missing_column_is_ignored(self):
        df = pd.DataFrame({"a": [["x"]]})
        result = remove_brackets_from_column(df, columns=["a", "nonexistent"])
        assert list(result.columns) == ["a"]
