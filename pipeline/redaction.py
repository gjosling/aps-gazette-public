"""
redaction.py — removal of personal contact details from release columns.

Used by 07_clean_text.py (to redact) and validation.py (to check the result).

Policy (docs/data_dictionary.md, "Contact-detail redaction"): email addresses,
Australian telephone numbers and the names of contact officers are replaced with
[email redacted], [phone redacted] and [name redacted]. Position numbers, salaries,
dates, agency and team names stay.

  redact_text(text)    free text: addresses, numbers, contact officer names
  redact_field(value)  short structured fields: the same, but a value that is nothing
                       except a contact detail becomes null, because a marker is not
                       a position number or an agency
  residual(text)       the kinds of contact detail still present. It looks for the same number
                       formats as the rules above, so it shows that they ran and not that
                       they are complete. contact_check.py is the independent check

All functions are idempotent and never print the text they work on.

A contact officer name is two or more consecutive capitalised words that are not in
redaction_nonname_words.txt, where the words either directly follow a contact phrase
("please contact", "contact officer", "for enquiries", "contact") or are directly
joined to a redacted number or address ("<name>, Director People, on [phone redacted]").
Known limits: a first name alone, a surname that is also an ordinary listed word, and
a name with no contact phrase or contact detail beside it are not removed.
"""

import re
from pathlib import Path

# Stamped into release metadata as redaction_method_version. Bump on any change of rule.
# 2026-07-v1 is the earlier method in 07_clean_text.py, which releases to 1.10.0 used.
REDACTION_METHOD_VERSION = "2026-12-v3"

EMAIL_MARK, PHONE_MARK, NAME_MARK = "[email redacted]", "[phone redacted]", "[name redacted]"

# ── Email addresses ────────────────────────────────────────────────────────────

_TLD = r'(?:com|net|org|gov|edu|asn|info|au)\b(?:\.au\b)?'
_EMAIL_RE = re.compile(
    r"[\w.%+'\-]+@[\w.\-]+\.[a-zA-Z]{2,}"                               # ordinary form
    rf"|[\w.%+'\-]+\s?@\s?(?:[\w\-]+[.,])+{_TLD}"                       # "name @agency.gov.au", "@agency,gov.au"
    rf"|[\w.%+'\-]+@[\w&\-]+{_TLD}"                                     # "name@agencycom.au"
    r"|\b[\w\-]+\.[\w\-]+@[a-zA-Z][\w\-]{2,}"                           # "first.last@agency", no top-level domain
    rf"|[\w.%+'\-]+\s?[\[({{]\s?at\s?[\])}}]\s?[\w\-]+(?:\.[\w\-]+)*\.{_TLD}",   # "name (at) agency.gov.au"
    re.IGNORECASE,
)

# ── Telephone numbers ──────────────────────────────────────────────────────────

_SEP = r'[\s.\-\u2010-\u2015]'
_START = r'(?<![\d/=_$])(?<!\w-)(?<!\d[.,])'      # not inside a longer number, a URL or a reference code
_END = r'(?!\d)(?![/_]\w)(?!-\w)'
_PHONE_RE = re.compile(
    rf'(?<!\w)\+\s?6\s?1(?:[\s.\-\u2010-\u2015()]*\d){{8,10}}(?!\d)'      # +61, any grouping, optional (0)
    rf'|(?<!\w)\+\s?[1-9]\d{{0,2}}(?:[\s.\-\u2010-\u2015()]{{0,2}}\d){{8,11}}(?!\d)'   # other country codes
    rf'|{_START}(?:0011\s?|00)61(?:[\s.\-()]*\d){{9}}{_END}'              # 0061
    rf'|{_START}61{_SEP}?(?:4\d{{2}}{_SEP}?\d{{3}}{_SEP}?\d{{3}}|[2378]{_SEP}?\d{{4}}{_SEP}?\d{{4}}){_END}'
    rf'|{_START}0{_SEP}?4(?:{_SEP}?\d){{8}}{_END}'                        # mobile, any grouping
    rf'|{_START}\(\s?0\s?[2378]\s?\)(?:{_SEP}{{0,2}}\d){{8}}(?!\d)'       # (0X) XXXX XXXX
    rf'|{_START}0{_SEP}?[2378](?:{_SEP}?\d){{8}}{_END}'                   # 0X XXXX XXXX, any grouping
    rf'|{_START}1[38]00(?:{_SEP}?\d){{6}}{_END}'                          # 1300/1800
)
# The short national form is six digits, so it is only looked for in free text.
_PHONE_13_RE = re.compile(rf'{_START}(?<!\$\s)13(?:{_SEP}?\d{{2}}){{2}}(?!\d)(?!,\d)(?![/_]\w)(?!-\w)')
# Numbers with a wrong or local digit count count only straight after a telephone word.
_PHONE_LABEL_RE = re.compile(
    r'(?i)(\b(?:ph|phone|tel|telephone|mobile|mob|call|fax)\b(?:\s+(?:number|no|on))?[\s:.\u2010-\u2015\-(]{0,4})'
    r'(\(?\d(?:[\s.\-\u2010-\u2015()]?\d){7,11})(?![\d/])'
)
# "on 6200 0000", but not the years "2024 2025"
_PHONE_LOCAL_RE = re.compile(r'(\b(?:on|call)\s)(?!(?:19|20)\d{2}\D?(?:19|20)\d{2})([2-9]\d{3}[ \-]\d{4})(?![\d/\-])')

# "6200 0000", an eight-digit number without its area code. In free text this form is a telephone
# number, unless it is a pair of years, follows a label such as "position", or is a time.
_PHONE_8_RE = re.compile(
    rf'(?i)((?:\b(?:position|positions|vacancy|reference|ref|job|meeting|requisition|id|pn)\b[^\w\[\]]{{0,3}}'
    rf'(?:(?:no|number|numbers|id|ref)\b[^\w\[\]]{{0,3}})?)?)'
    rf'{_START}(?!(?:19|20)\d{{2}})([2-9]\d{{3}}[ \u00a0]\d{{4}}){_END}(?!\s?(?:hours|hrs|[ap]m)\b)'
)
# An area code or mobile prefix, then groups with a digit or a bracket too few or too many:
# "(02) 6200 000", "02) 6200 0000", "02 – 6200 0000", "(0400) 000 000", "0400 000 00".
_PHONE_MISTYPED_RE = re.compile(
    rf'{_START}(?:'
    r'\(?\s?0\s?[1-8]\s?\)[\s\u2010-\u2015-]{0,3}(?!(?:19|20)\d{2}\b)\d{3,4}[ \u00a0-]?\d{3,5}'
    r'|0[2378][ \u00a0][\u2010-\u2015-]?[ \u00a0]?(?!(?:19|20)\d{2}\b)\d{3,4}[ \u00a0]\d{3,5}'
    r'|\(04\d{2}\)\s?\d{3}[ \u00a0]?\d{3}'
    r'|04\d{2}[ \u00a0]\d{3}[ \u00a0]\d{2,4}'
    rf'){_END}'
)
# Any 8 to 11 digits that directly follow a redacted name or address.
_PHONE_AFTER_MARK_RE = re.compile(
    r'(\[(?:name|email) redacted\][\s,:(\u2010-\u2015-]{0,4}(?:(?:on|at|via|or|and|and/or|phone|ph|tel|mobile)\b[\s:]{0,3}){0,2})'
    rf'(?!(?:19|20)\d{{2}}\D)([02-9](?:[ \u00a0]?\d){{7,10}}){_END}'
)

_DIGIT_HINT = re.compile(r'\d[\d\s.\-\u2010-\u2015()]{4,}\d')


# Earlier releases replaced the end of an international number and left its prefix.
_PREFIX_RE = re.compile(r'\+\s?61\s?(?:\(0\)\s?)?(?=\[phone redacted\])')


def _phones(text: str, free_text: bool) -> str:
    if "+" in text:
        text = _PREFIX_RE.sub('', text)
    if not _DIGIT_HINT.search(text):
        return text
    text = _PHONE_RE.sub(PHONE_MARK, text)
    if free_text:
        text = _PHONE_13_RE.sub(PHONE_MARK, text)
        text = _PHONE_LABEL_RE.sub(lambda m: m[1] + PHONE_MARK, text)
        text = _PHONE_LOCAL_RE.sub(lambda m: m[1] + PHONE_MARK, text)
        text = _PHONE_MISTYPED_RE.sub(PHONE_MARK, text)
        text = _PHONE_8_RE.sub(lambda m: m[0] if m[1] else PHONE_MARK, text)
    return text


# ── Contact officer names ──────────────────────────────────────────────────────

NONNAME = frozenset(
    line.strip() for line in
    (Path(__file__).resolve().parent / "redaction_nonname_words.txt").read_text().splitlines()
    if line.strip() and not line.startswith("#")
)
_WORD = r"[A-Z][\w'\u2019]*[a-z][\w'\u2019]*(?:-[A-Za-z][\w'\u2019]+)*"
_WORD_RE = re.compile(rf"{_WORD}|[A-Z]{{3,}}|[A-Z]\b\.?|\b(?:van|von|der|den|de|da|di|la|le|bin|al)\b")
_RUN_RE = re.compile(rf"{_WORD}(?: +(?:{_WORD_RE.pattern}))+")
_PLACE_RE = re.compile(r'Alice Springs|Murray[ -]Darling|Port \w+|Mount \w+|Norfolk Island|Christmas Island'
                       r'|New South Wales|North Queensland|South Wales|Indian Ocean')
_TEAM_NEXT_RE = re.compile(r'\s+(?:[Tt]eam|[Bb]ranch|[Ss]ection|[Uu]nit|[Ii]nbox|[Mm]ailbox|[Hh]elpdesk|Recruitment|Assist)\b')
_TRIGGER_RE = re.compile(
    r"(?i:\b(?:contact(?:ing)?(?:\s+(?:officer|person|name))?|for\s+enquiries(?:\s+contact)?)\b)[\s:,\-\u2010-\u2015]*"
    r"(?:(?:Dr|Mr|Mrs|Ms|Miss|Prof|Professor)\.?\s+)?"
)
# "[name redacted] or <name>": the second contact officer
_SECOND_RE = re.compile(r"\[name redacted\],?\s+(?:or|and|&)\s+(?:(?:Dr|Mr|Mrs|Ms|Miss|Prof|Professor)\.?\s+)?")
_MARK = r'\[(?:phone|email) redacted\]'
_MARK_RE = re.compile(_MARK)
# What may stand between a name and the number or address it belongs to.
_JOIN_RE = re.compile(
    r"(?:\s+(?:at|from|of)\s+(?:[A-Z][\w.&'\u2019-]*\s*){1,4})?"      # "<name> at Recruiter Global on"
    r"\s*(?:[,(|/:\u2010-\u2015\-](?:[^.!?\[\]]|\[name redacted\]){0,90}?)?"
    r"(?:\s*(?:\b(?:on|via|at|by|through|or|and|phone|ph|mobile|mob|[mtpe]|tel|telephone|number|email|e-mail"
    r"|address|directly|contact|the|following|emailing|calling|telephoning|either|during business hours|please|call)\b|\[name redacted\])[\s:.,()|/\u2010-\u2015\-]*)*\s*",
    re.IGNORECASE,
)
_AFTER_RE = re.compile(rf'({_MARK}\s*\(\s*)({_RUN_RE.pattern})(\s*\))')


def _names_in(run: str) -> list[tuple[int, int]]:
    """Spans inside a run of capitalised words that read as a personal name."""
    if _PLACE_RE.search(run):
        return []
    spans, start, end, count = [], None, None, 0
    for m in _WORD_RE.finditer(run):
        word = re.sub(r"['\u2019]s$", "", m[0]).lower().rstrip(".")
        known = word in NONNAME or any(part in NONNAME for part in word.split("-") if "-" in word)
        if known:
            if count >= 2:
                spans.append((start, end))
            start, count = None, 0
            continue
        full = len(word) > 1 and (m[0][0].isupper())
        if start is None:
            if not full or m[0].isupper():
                continue                              # an initial, a particle or an acronym starts no name
            start = m.start()
        if full:
            count += 1
            end = m.end()
    if count >= 2:
        spans.append((start, end))
    return spans


def _names_after(trigger, text: str) -> str:
    out, last = [], 0
    for t in trigger.finditer(text):
        if t.end() < last:
            continue
        run = _RUN_RE.match(text, t.end())
        spans = _names_in(run[0]) if run else []
        if spans and not _TEAM_NEXT_RE.match(text, t.end() + spans[0][1]):
            out += [text[last:t.end() + spans[0][0]], NAME_MARK]
            last = t.end() + spans[0][1]
    return "".join(out) + text[last:] if out else text


def _names(text: str) -> str:
    # 1. straight after a contact phrase, then straight after a name found that way
    text = _names_after(_TRIGGER_RE, text)
    if NAME_MARK in text:
        text = _names_after(_SECOND_RE, text)

    # 2. joined to a redacted number or address
    if not _MARK_RE.search(text):
        return text
    changed = True
    while changed:                                    # "<name> or <name> on [phone redacted]"
        changed = False
        for mark in reversed(list(_MARK_RE.finditer(text))):
            low = max(0, mark.start() - 180)
            for run in reversed(list(_RUN_RE.finditer(text, low, mark.start()))):
                spans = _names_in(run[0])
                if not spans:
                    continue
                a, b = run.start() + spans[-1][0], run.start() + spans[-1][1]
                if _TEAM_NEXT_RE.match(text, b):
                    continue
                gap = re.sub(r'^(?:\s+[A-Z][\w&-]*)+', ' ,', text[b:mark.start()]) if b < run.end() else text[b:mark.start()]
                if _JOIN_RE.fullmatch(gap):
                    text = text[:a] + NAME_MARK + text[b:]
                    changed = True
                break
    return _AFTER_RE.sub(lambda m: m[1] + NAME_MARK + m[3] if _names_in(m[2]) else m[0], text)


# ── Entry points ───────────────────────────────────────────────────────────────

FREE_TEXT_COLUMNS = ("description", "description_clean", "duties_text")
FIELD_COLUMNS = (
    "agency", "division", "branch", "job_title", "job_type", "location", "location_normalised",
    "salary", "classification", "classification_code", "position_number", "closing_date_raw",
    "office_arrangement", "office_arrangement_details", "agency_website",
)


def redact_text(text):
    if not isinstance(text, str):
        return text
    if "@" in text or "at]" in text.lower() or "at)" in text.lower():
        text = _EMAIL_RE.sub(EMAIL_MARK, text)
    text = _names(_phones(text, free_text=True))
    joined = _PHONE_AFTER_MARK_RE.sub(lambda m: m[1] + PHONE_MARK, text) if _DIGIT_HINT.search(text) else text
    return text if joined == text else _names(joined)      # the new mark can show another name


def redact_field(value):
    if not isinstance(value, str):
        return value
    new = _EMAIL_RE.sub(EMAIL_MARK, value) if "@" in value else value
    new = _phones(new, free_text=False)
    if new == value:
        return value
    new = _names(new)
    rest = re.sub(r'\[(?:email|phone|name) redacted\]', '', new)
    return new if re.search(r'\w', rest) else None


def redact_frame(df) -> dict[str, int]:
    """Redact every text column of `df` in place. Returns changed rows by column."""
    changed = {}
    for columns, function in ((FREE_TEXT_COLUMNS, redact_text), (FIELD_COLUMNS, redact_field)):
        for col in columns:
            if col not in df.columns:
                continue
            before = df[col].astype(object)
            after = before.map(function)
            differs = before.notna() & (before != after)
            df[col] = after.where(after.notna(), None)
            changed[col] = int(differs.sum())
    return changed


# ── Independent check ──────────────────────────────────────────────────────────

# kind: (text that must be present, pattern). The first is only there for speed.
_RESIDUAL = {
    "email address": ("@", re.compile(r'[\w.]\s?@\s?[\w-]+\.\w|\w\.\w+@\w')),
    "international number": ("+", re.compile(r'\+\s?61[\s()]*\d')),
    "ten-digit number": ("0", re.compile(
        r'(?:\(0[2378]\) ?|(?<![\d/=_.,$-])0[23478][ -]?)(?:\d[ -]?){7}\d(?![\d/_-])')),
    "name before a redacted number": ("[phone redacted]", re.compile(
        r'[Cc]ontact ([A-Z][a-z]+) ([A-Z][a-z]+) on \[phone redacted\]')),
}


def residual(text) -> list[str]:
    if not isinstance(text, str):
        return []
    found = []
    for kind, (hint, pattern) in _RESIDUAL.items():
        m = pattern.search(text) if hint in text else None
        if m and not (m.groups() and any(g.lower() in NONNAME for g in m.groups())):
            found.append(kind)
    return found
