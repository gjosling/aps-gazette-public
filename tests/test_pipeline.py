"""Regression tests for redaction, parsing and salary normalisation.

Run: .venv/bin/python -m unittest discover -s tests

Every name, number and address here is invented. Never add a value from a notice.
"""

import importlib.util
import sys
import unittest
from pathlib import Path

import pandas as pd

PIPELINE = Path(__file__).resolve().parent.parent / "pipeline"
sys.path.insert(0, str(PIPELINE))
import redaction
import validation


def load(filename):
    spec = importlib.util.spec_from_file_location(filename[3:-3], PIPELINE / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


parse, normalise = load("02_parse.py"), load("03_normalise.py")
E, P, N = redaction.EMAIL_MARK, redaction.PHONE_MARK, redaction.NAME_MARK


class Redaction(unittest.TestCase):
    def check(self, cases):
        for text, expected in cases.items():
            with self.subTest(text=text):
                result = redaction.redact_text(text)
                self.assertEqual(result, expected)
                self.assertEqual(redaction.redact_text(result), result, "not idempotent")
                self.assertEqual(redaction.residual(result), [])

    def test_telephone_formats(self):
        self.check({f"Call {number} today": f"Call {P} today" for number in (
            "02 6000 0000", "(02) 6000 0000", "0400 000 000", "0400 00 00 00", "0400000000",
            "+61 2 6000 0000", "+61 400 000 000", "+61 (0)2 6000 0000", "+ 61 2 6000 0000",
            "+61400000000", "+61-2-6000-0000", "61 400 000 000", "0011 61 2 6000 0000",
            "1800 000 000", "1300 000 000", "13 00 00", "02 600 00000", "+64 4 000 0000")})
        self.check({"+61 [phone redacted]": P, "Phone: 6200 0000.": f"Phone: {P}."})

    def test_email_formats(self):
        self.check({f"Write to {address} today": f"Write to {E} today" for address in (
            "sam.sampleton@agency.gov.au", "sam.sampleton@agency", "jobs @agency.gov.au",
            "jobs@agency,gov.au", "jobs(at)agency.gov.au")})

    def test_names_beside_contact_phrases(self):
        self.check({
            "Please contact Sam Sampleton on 02 6000 0000.": f"Please contact {N} on {P}.",
            "please contact Sam Sampleton.": f"please contact {N}.",
            "Contact Officer: Sam O'Sampleton, 0400 000 000": f"Contact Officer: {N}, {P}",
            "contact Sam McSampleton-Pretend via email a@b.gov.au": f"contact {N} via email {E}",
            "contact Sam van der Sampleton on 0400 000 000": f"contact {N} on {P}",
        })

    def test_names_joined_to_a_number(self):
        self.check({
            "Sam Sampleton, Director People, on 0400 000 000": f"{N}, Director People, on {P}",
            "Sam Sampleton or Kim Pretendson on 0400 000 000": f"{N} or {N} on {P}",
            "directed to Sam Sampleton by emailing a@b.gov.au": f"directed to {N} by emailing {E}",
            "Sam Sampleton at Pretend Global on 0400 000 000": f"{N} at Pretend Global on {P}",
            "a@b.gov.au (Sam Sampleton)": f"{E} ({N})",
        })

    def test_legitimate_text_stays(self):
        for text in (
            "please contact Human Resources about the National Disability Insurance Agency.",
            "Please contact the agency.", "the 2022-2023 plan and 2013 2014 results",
            "Enterprise Agreement 2024-2027", "position 21310541, ref 0013 1234, EXT-2024-0001",
            "$131,450 to $131450", "life@work and Data@ABS", "Assistive Technology (AT) team",
            "https://example.gov.au/0299/99-02-2000-000-1.pdf", "close at 11:30pm on 2 April 2026",
            "Sam Sampleton Medal winners work here.",
        ):
            with self.subTest(text=text):
                self.assertEqual(redaction.redact_text(text), text)

    def test_team_names_stay(self):
        self.check({
            "contact Human Resources on 1800 000 000": f"contact Human Resources on {P}",
            "contact Pretend Sampleton Recruitment on 1800 000 000": f"contact Pretend Sampleton Recruitment on {P}",
        })

    def test_structured_fields(self):
        field = redaction.redact_field
        self.assertIsNone(field("sam.sampleton@agency.gov.au"))
        self.assertEqual(field("Branch of Pretend 0400 000 000 ICT"), f"Branch of Pretend {P} ICT")
        for value in ("25/Jobs@ABS_APS5", "2023-2024 00012", "00061234", "13 10 10", "$95,000 - $110,000"):
            self.assertEqual(field(value), value)

    def test_validation_blocks_and_never_shows_the_value(self):
        frame = pd.DataFrame({"vacancy_no": ["VN-1"], "description_clean": ["x"],
                              "division": ["Sam 0400 000 000"]})
        findings = validation.check_contact_details(frame, {})
        self.assertEqual([f.severity for f in findings], [validation.FAIL])
        self.assertNotIn("0400", findings[0].detail)
        redaction.redact_frame(frame)
        self.assertEqual(validation.check_contact_details(frame, {}), [])


NOTICE = """Vacancy VN-0000001
Closing Date:Thursday 01 January 2026

Department of Pretend

Job Title

Officer

Agency Website

https://agency.gov.au/

{body}

Position Contact

Sam Sampleton, 02 6000 0000

This notice is part of the electronic Gazette
"""


class Parsing(unittest.TestCase):
    def notice(self, body):
        return parse.parse_notice(NOTICE.format(body=body), "PS1", "2026-01-01")

    def test_split_label_keeps_the_body_out_of_the_website(self):
        for body in ("Job\nhttps://ats.example.com/1\nDescription https://ats.example.com/1\n\nWe do the work.",
                     "Job\n•\nDescription https://ats.example.com/1\n\nWe do the work.",
                     "Job Description Apply here https://ats.example.com/1\n\nWe do the work."):
            with self.subTest(body=body):
                record = self.notice(body)
                self.assertEqual(record["agency_website"], "https://agency.gov.au/")
                self.assertEqual(record["description"], "We do the work.")

    def test_website_without_a_scheme(self):
        text = NOTICE.format(body="Job Description Apply here https://ats.example.com/1\n\nWe do the work.")
        record = parse.parse_notice(text.replace("https://agency.gov.au/", "www.agency.gov.au"), "PS1", "2026-01-01")
        self.assertEqual(record["description"], "We do the work.")

    def test_text_beside_a_split_label_is_kept(self):
        record = self.notice("Lodge applications on-line\nJob\nas the website says.\nDescription We do the work.")
        self.assertEqual(record["description"], "Lodge applications on-line as the website says. We do the work.")

    def test_a_link_far_down_does_not_cut_the_description(self):
        start = "We do the work. " * 40
        record = self.notice(f"Job Description\n\n{start}\nhttps://agency.gov.au/more\nMore text.")
        self.assertTrue(record["description"].startswith("We do the work."))
        self.assertTrue(record["description"].endswith("More text."))

    def test_the_link_of_the_label_is_removed(self):
        record = self.notice("Job Description\n\nDuties\n\nhttps://ats.example.com/1\n\nWe do the work.")
        self.assertEqual(record["description"], "We do the work.")


class Salary(unittest.TestCase):
    def test_ranges(self):
        for text, expected in {
            "$95,000 - $110,000": (95000, 110000), "$95000.50 - $110000.75": (95000.5, 110000.75),
            "$95,000 -": (95000, None), "- $110,000": (None, 110000), "$35 - $40": (35, 40),
            "$1 - $100": (None, None), "$1.00 - $200.00": (None, None), "$0 - $110,000": (None, 110000),
            "from $95,000": (95000, None), "Negotiable": (None, None), None: (None, None),
        }.items():
            with self.subTest(text=text):
                self.assertEqual(normalise._parse_salary(text), expected)


if __name__ == "__main__":
    unittest.main()
