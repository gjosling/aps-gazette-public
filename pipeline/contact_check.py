"""
contact_check.py — independent check that no contact detail is left in a release.

It does not import redaction.py and shares no pattern or word list with it. redaction.py
looks for known number formats. This module works the other way round:

  1. It reads every group of digits and joins the groups that only spaces, points, hyphens
     or brackets separate. The way a number is grouped does not matter.
  2. It looks at the digits: does the Australian numbering plan allow this number?
  3. It looks at the words around it: does the text present it as a way to contact
     somebody, or as a position number, a year, a time, an amount or a meeting code?

A number is reported if the plan allows it and nothing says that it is something else, or
if the text presents it as a contact even though the digits are wrong (a digit too few).

  numbers_left(text)   kinds of number found, for one value
  names_left(frame)    vacancies where a word that is not in the ordinary vocabulary of the
                       release stands as a two-word name directly beside a redacted detail

Both return kinds and vacancy numbers only, never the text.

Limits: a number of fewer than eight digits, such as an extension, is not reported. Codes
to join an online meeting are not reported: they are labelled and identify no person.
A name with no redacted detail beside it cannot be found here. The rules were tuned with the
releases of 2020 to 2026, so a clean result is strong evidence for them and weaker for later issues.
"""

import re
from collections import Counter

_GROUP = re.compile(r"\d+")
_LONG_ENOUGH = re.compile(r"\d[\d\s().\u2010-\u2015-]{6,}")        # only for speed
_GLUE = set(" \t\n\u00a0.-()\u2010\u2011\u2012\u2013\u2014\u2015")
_WORDS = re.compile(r"[a-z]+")

CONTACT_WORDS = {"contact", "phone", "telephone", "tel", "ph", "mobile", "mob", "call", "calling",
                 "ring", "fax", "enquiries", "speak"}
OTHER_LABELS = {"position", "positions", "vacancy", "vacancies", "reference", "ref", "requisition",
                "job", "id", "pn", "abn", "acn", "passcode", "pin", "conference", "meeting", "isbn",
                "standard", "standards", "iso", "between", "from", "years", "hours", "tty"}
MARKS = ("[name redacted]", "[email redacted]", "[phone redacted]")


def _is_year(group: str) -> bool:
    return len(group) == 4 and group[:2] in ("19", "20")


def _is_time(group: str) -> bool:
    return len(group) == 4 and int(group[:2]) < 24 and int(group[2:]) < 60


def _runs(text: str):
    """Lists of digit groups that nothing but glue of up to three characters separates."""
    run: list = []
    for m in _GROUP.finditer(text):
        if run:
            between = text[run[-1].end():m.start()]
            if len(between) > 3 or not set(between) <= _GLUE:
                yield run
                run = []
        run.append(m)
    if run:
        yield run


def _plan(groups: list[str]) -> str | None:
    """What the numbering plan says about these groups."""
    digits = "".join(groups)
    if digits.startswith("0061"):
        digits = "0" + digits[4:].lstrip("0")
    elif digits.startswith("61") and len(digits) in (11, 12):
        digits = "0" + digits[2:].lstrip("0")
    if len(digits) == 10 and digits[0] == "0" and digits[1] in "23478":
        return "national number"
    if len(digits) == 10 and digits[:4] in ("1300", "1800"):
        return "service number"
    if len(digits) == 8 and [len(g) for g in groups] == [4, 4] and digits[0] in "23456789":
        return "local number"
    return None


def _presented_as(before: str, after: str) -> str | None:
    """"contact", "other" or None, from the closest words and marks around a number."""
    low = before.lower()
    tail = low.rstrip(" ,:;(-/\u2013\u2014")
    for joiner in ("and/or", " or", " on", " at", " via", " and", ",or"):
        if tail.endswith(joiner):
            tail = tail[:-len(joiner)].rstrip(" ,:;(-/")
            break
    if tail.endswith(("[name redacted]", "[email redacted]")):
        return "contact"
    if after.lower().lstrip(" ,;/(-").startswith(("[email redacted]", "or [email redacted]")):
        return "contact"
    clause = re.split(r"[.!?;\]]\s", low)[-1]
    for word in reversed(_WORDS.findall(clause)[-6:]):          # the closest label decides
        if word in CONTACT_WORDS:
            return "contact"
        if word in OTHER_LABELS:
            return "other"
    return None


def _label_is_next(text: str, start: int) -> bool:
    """Eight digits written as one group are mostly a position number, so the contact word or
    the redacted detail must stand within two words of them."""
    near = text[max(0, start - 45):start].lower()
    words = _WORDS.findall(near)[-2:]
    return any(w in CONTACT_WORDS or w == "redacted" for w in words)


def numbers_left(text, structured: bool = False) -> list[str]:
    """structured: the value is a field such as position_number, where "6200 0000" is ordinary."""
    if not isinstance(text, str) or not _LONG_ENOUGH.search(text):
        return []
    found = []
    for run in _runs(text):
        if sum(len(m[0]) for m in run) < 8:
            continue
        i = 0
        while i < len(run):
            hit = None
            for j in range(min(len(run), i + 10), i, -1):       # the longest reading first
                part = run[i:j]
                groups = [m[0] for m in part]
                n = sum(map(len, groups))
                if not 8 <= n <= 13:
                    continue
                start, end = part[0].start(), part[-1].end()
                joined_before = text[max(0, start - 2):start]
                if start and (joined_before[-1] in "$/_=" or re.search(r"\w-$|\d[.,]$", joined_before)):
                    continue                                    # an amount, an address or a code
                if re.match(r"[/_]\w|-\w|,\d{3}|\.\d|\s?#", text[end:end + 4]):
                    continue                                    # "#" ends a code for a meeting
                inside = text[start:end]
                if "." in inside and max(map(len, groups)) < 2:
                    continue                                    # a numbered list
                if all(_is_year(g) for g in groups if len(g) == 4) and any(_is_year(g) for g in groups):
                    continue
                dashed = re.search("[-\u2010-\u2015]", inside) is not None
                if len(groups) == 2 and dashed and all(map(_is_time, groups)):
                    continue                                    # "0800 - 1700"
                if re.match(r"\s?(?:[ap]m|hrs|hours)\b", text[end:end + 7]):
                    continue
                plan = _plan(groups)
                role = _presented_as(text[max(0, start - 70):start], text[end:end + 25])
                if role == "other":
                    continue
                if plan == "local number" and role != "contact" and (dashed or structured):
                    continue                                    # "AS 3745-2010", "6200-0000"
                if plan and (len(groups) > 1 or role == "contact"):
                    hit = plan
                elif role == "contact" and n <= 11 and (len(groups) > 1 or n != 8 or _label_is_next(text, start)):
                    hit = "number presented as a contact"
                elif n in (9, 10, 11) and len(groups) > 1 and re.match(r"0\d?\)", text[start:start + 3]):
                    hit = "area code with a wrong number of digits"
                if hit:
                    found.append(hit)
                    i = j - 1
                    break
            i += 1
    return found


# ── Names beside a redacted detail ─────────────────────────────────────────────

_CAPITALISED = r"[A-Z][a-z'\u2019]+[A-Za-z'\u2019-]*"
_BESIDE = re.compile(
    rf"({_CAPITALISED}) ({_CAPITALISED})(?:\s*[,:(-]\s*|\s+(?:on|at|via|or)\s+|\s+)\[(?:phone|email) redacted\]"
    rf"|\[name redacted\](?:,? \[phone redacted\])?,? (?:or|and|&) ({_CAPITALISED}) ({_CAPITALISED})")


def ordinary_words(texts, at_least: int = 3) -> set[str]:
    """Words that at least this many texts write in lower case."""
    seen = Counter()
    for t in texts:
        if isinstance(t, str):
            seen.update(set(re.findall(r"(?<![\w'\u2019-])[a-z]{2,}(?![\w'\u2019-])", t)))
    return {w for w, n in seen.items() if n >= at_least}


def names_left(df) -> list[str]:
    """Vacancy numbers with two capitalised words beside a redacted detail, where neither word
    is an ordinary word, or part of an agency, division, branch or place name in the release."""
    known = ordinary_words(df["description"])
    for col in ("agency", "agency_canonical", "division", "branch", "location", "job_title"):
        if col in df:
            counts = Counter()
            for value in df[col].dropna().unique():
                counts.update(set(_WORDS.findall(str(value).lower())))
            known |= {w for w, n in counts.items() if n >= 3}
    out = []
    for vn, text in zip(df["vacancy_no"], df["description"]):
        if not isinstance(text, str) or "redacted]" not in text:
            continue
        for m in _BESIDE.finditer(text):
            words = [re.sub(r"['\u2019]s?$", "", w).lower() for w in m.groups() if w]
            if not any(w in known for w in words):
                out.append(vn)
                break
    return out
