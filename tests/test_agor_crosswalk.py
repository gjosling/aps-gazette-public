"""The AGOR crosswalk must never add, drop or wrongly assign a notice. The register rows are invented."""

import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))
import agor_crosswalk as ac

REGISTER = pd.DataFrame([
    ("2022-01-01", "Office of Tides", "O-1"), ("2023-01-01", "Office of Tides and Rivers", "O-1"),
    ("2023-01-01", "Lake Commission", "O-2"), ("2023-01-01", "Lake Commission", "B-2"),
    ("2023-01-01", "Bureau of Dunes Limited", "O-3"), ("2017-01-01", "Old Reef Board", None),
    ("2023-01-01", "Joint Court (Division 1)", "B-4"), ("2023-01-01", "Joint Court (Division 2)", "B-5"),
], columns=["snapshot_date", "title", "agor_id"])


def crosswalk(*rows):
    columns = ["agency_canonical", "mapping_status", "agor_id", "agor_title", "agor_id_first_snapshot",
               "related_agor_ids", "related_agor_id_periods", "agor_id_use"]
    return pd.DataFrame(rows, columns=columns).assign(agor_reference_date="2023-01-01")


GOOD = crosswalk(("Bureau of Dunes", "mapped", "O-3", "Bureau of Dunes Limited", "2023-01-01", "", "", "current_identity_only"),
                 ("Joint Court", "related_only", "", "", "", "B-4;B-5",
                  "B-4 2023-01-01/2023-01-01;B-5 2023-01-01/2023-01-01", ""))


class CommittedFile(unittest.TestCase):
    def setUp(self):
        self.table = ac.load()

    def test_structure(self):
        self.assertEqual(ac.problems(self.table), [])
        self.assertEqual(self.table["mapping_status"].value_counts().to_dict(),
                         {"mapped": 17, "related_only": 1, "outside_agor": 1, "unresolved": 3})
        self.assertTrue((self.table[["agor_reference_date", "provenance", "note", "review"]] != "").all().all())

    def test_the_ombudsman_identifier_is_not_shown_as_historical(self):
        row = self.table.set_index("agency_canonical").loc["Fair Work Ombudsman"]
        self.assertEqual((row["agor_id"], row["agor_id_use"], row["related_agor_ids"], row["relationship"]),
                         ("O-007950", "current_identity_only", "O-000837", "earlier_entry_same_body"))

    def test_every_name_is_an_agency_canonical(self):
        source = (ROOT / "pipeline" / "04_build_crosswalk.py").read_text()
        self.assertEqual([n for n in self.table["agency_canonical"] if f'"{n}"' not in source], [])


class Join(unittest.TestCase):
    def test_every_notice_stays_once_and_in_order(self):
        notices = pd.DataFrame({"vacancy_no": list("abcdefg"), "agency_canonical": [
            "Joint Court", "Bureau of Dunes", "Office of Tides", "Lake Commission", None, "Bureau of Dunes", "Old Reef Board"],
            "first_gazetted_date": pd.to_datetime(["2023-02-01", "2022-05-01"] + ["2023-02-01"] * 5)})
        out = ac.join(notices, REGISTER, GOOD)
        self.assertTrue(out[notices.columns.tolist()].equals(notices))
        self.assertEqual(out["agor_id"].fillna("").tolist(), ["", "O-3", "O-1", "", "", "O-3", ""])
        self.assertEqual(out["before_agor_id"].tolist(), [False, True, False, False, False, False, False])
        self.assertEqual(out["agor_match"][[0, 3, 6]].tolist(), ["related_only", "ambiguous_title", "not_in_register"])

    def test_the_crosswalk_agrees_with_the_register(self):
        self.assertEqual(ac.problems(GOOD, REGISTER), [])
        for column, value in (("agor_id", "O-9"), ("agor_title", "Bureau of Dunes"), ("agor_id_first_snapshot", "2020-01-01"),
                              ("related_agor_id_periods", "O-3 2020-01-01/2023-01-01"), ("agor_id_use", "")):
            bad = GOOD.copy()
            bad.loc[0, column] = value
            self.assertTrue(ac.problems(bad, REGISTER), column)

    def test_a_second_row_for_a_name_is_found_and_stops_the_join(self):
        double = pd.concat([GOOD, GOOD.iloc[[0]]], ignore_index=True)
        self.assertTrue(ac.problems(double))

    def test_an_identifier_on_a_row_that_is_not_mapped_is_found(self):
        bad = GOOD.copy()
        bad.loc[1, "agor_id"] = "B-4"
        self.assertTrue(ac.problems(bad))


if __name__ == "__main__":
    unittest.main()
