"""Regression tests for redaction, parsing and salary normalisation.

Run: .venv/bin/python -m unittest discover -s tests

Every name, number and address here is invented. Never add a value from a notice.
"""

import importlib.util
import re
import sys
import unittest
from pathlib import Path

import pandas as pd

PIPELINE = Path(__file__).resolve().parent.parent / "pipeline"
sys.path.insert(0, str(PIPELINE))
import contact_check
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

    # The forms that the 1.11.0 candidate of 2026-12-24 still had. All details are invented.
    LEFT_BEHIND = {
        "Contact Officer: Sam Sampleton, 6200 0000": f"Contact Officer: {N}, {P}",
        "Contact Officer: Sam Sampleton 6200 0000 / a@b.gov.au": f"Contact Officer: {N} {P} / {E}",
        "Contact Officer: Sam Sampleton, 6200 0000 or Kim Pretendson, 6200 0001 To apply":
            f"Contact Officer: {N}, {P} or {N}, {P} To apply",
        "Please contact Sam Sampleton or Kim Pretendson at Pretend Global": f"Please contact {N} or {N} at Pretend Global",
        "please contact Su-lin Sampleton on 02 6000 0000": f"please contact {N} on {P}",
        "contact the Recruitment Team via 6200 0000 (option #1).": f"contact the Recruitment Team via {P} (option #1).",
        "write to a@b.gov.au and/or 6200 0000.": f"write to {E} and/or {P}.",
        "please contact Sam Sampleton on (0400) 000 000 today": f"please contact {N} on {P} today",
        "a@b.gov.au or phone (02) 6200 000 about it": f"{E} or phone {P} about it",
        "please contact Sam Sampleton on (02) 6200 00000.": f"please contact {N} on {P}.",
        "02) 6200 0000 The agency": f"{P} The agency",
        "or call Sam Sampleton on 02 – 6200 0000.": f"or call {N} on {P}.",
        "contact Sam Sampleton on 080000000 Applications": f"contact {N} on {P} Applications",
        "contact the Talent Team on (01) 6200 0000 or a@b.gov.au": f"contact the Talent Team on {P} or {E}",
    }
    NOT_CONTACTS = (
        "Team Leader (Position ref: 6200 0000)", "position number: 62000000 full details", "$62 000 to $75 000",
        "Join the meeting. Meeting ID: 362 000 000 000 Passcode: x", "Phone Conference ID: 620 000 000#",
        "the 2023 2024 plan, 2022 – 2026, 2024-25", "from 0800 - 1600 and 1500 - 2300 on weekdays",
        "closing Thursday, 9 June 2026 1130pm", "standards such as AS 3745-2010 planning for",
        "Security Operations (62000000, 62000001), act", "ABN 62 000 000 000", "refer VN-0700000 and EXT-2024-0001",
        "$95,000 - $110,000 plus 15.4%", "https://example.gov.au/2024/02/6200-0000.pdf",
        "roles: 62000000 - APS 6 - ongoing 62000001 - APS 5",
    )

    def test_forms_left_behind_by_the_first_candidate(self):
        self.check(self.LEFT_BEHIND)

    def test_numbers_that_are_not_contacts_stay(self):
        for text in self.NOT_CONTACTS:
            with self.subTest(text=text):
                self.assertEqual(redaction.redact_text(text), text)
                self.assertEqual(contact_check.numbers_left(text), [])

    def test_independent_check_finds_what_the_redaction_missed(self):
        """The check must report each number although the redaction does not run here."""
        for text, clean in self.LEFT_BEHIND.items():
            if P in clean:
                with self.subTest(text=text):
                    self.assertTrue(contact_check.numbers_left(text))
                    self.assertEqual(contact_check.numbers_left(clean), [])
        # Forms that redaction.py does not know at all are reported too.
        for text in ("Contact Officer: 6200-0000", "phone 0 2 6 2 0 0 0 0 0 0", "call 62.00.00.00"):
            with self.subTest(text=text):
                self.assertTrue(contact_check.numbers_left(text))
        self.assertEqual(contact_check.numbers_left("6200 0000", structured=True), [])

    def test_independent_check_finds_a_second_officer(self):
        rows = ["we work with the people of the region and contact them"] * 3
        frame = pd.DataFrame({"vacancy_no": ["VN-1", "VN-2", "VN-3", "VN-4", "VN-5"],
                              "description": rows + [f"contact {N} or Kim Pretendson at x", f"contact {N} or People Region"]})
        self.assertEqual(contact_check.names_left(frame), ["VN-4"])

    def test_independent_check_is_independent(self):
        source = Path(contact_check.__file__).read_text()
        imports = re.findall(r"^(?:from|import) (\w+)", source, re.M)
        self.assertEqual(sorted(imports), ["collections", "re"])
        self.assertNotIn("nonname", source)

    def test_independent_check_blocks_and_never_shows_the_value(self):
        frame = pd.DataFrame({"vacancy_no": ["VN-1"], "description_clean": ["Contact Officer: 6200-0000"]})
        self.assertEqual(validation.check_contact_details(frame, {}), [])
        found = validation.check_contacts_independently(frame, {})
        self.assertEqual([f.severity for f in found], [validation.FAIL])
        self.assertNotIn("6200", str(found))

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
