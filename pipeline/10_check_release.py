#!/usr/bin/env python3
"""
10_check_release.py — Decide whether a build may replace the public release.

Runs after step 08. Compares data/release/ with the current public release in
data/previous/ (r2_sync.py previous) and with the acquisition state. Any FAIL withholds the
build: r2_sync.py publish refuses a build that has no passing report here, and the last
public release stays. No person has to approve a build that passes.

The report, data/release_check.json, holds counts, dates and vacancy numbers. It never
holds a value from a notice.

Bounds are in data/expectations.json under "release_check". They are the maintainer's.
"""

import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release_io
import validation
from validation import FAIL, WARN, Finding

RELEASE, PREVIOUS = Path("data/release"), Path("data/previous")
PARQUET, META = "aps_gazette_vacancies.parquet", "aps_gazette_vacancies.meta.json"
REPORT = Path("data/release_check.json")

# Printed or fixed-rule columns. For the same source PDF and the same dataset_version they
# do not change between builds. description_clean is left out: it moves by design.
STABLE = ["job_title", "agency", "agency_canonical", "salary_min", "salary_max",
          "closing_date", "description"]


def is_christmas(d: date) -> bool:
    """APSC issues no regular gazette in this period."""
    return (d.month, d.day) >= (12, 21) or (d.month, d.day) <= (1, 10)


def _examples(vacancies) -> str:
    return ", ".join(sorted(map(str, vacancies))[:5])


def check_metadata(df, meta, prev_meta, schema, prev_schema) -> list:
    out = []
    if meta.get("pipeline_stage") != "08_classify_job_family":
        out.append(Finding(FAIL, "build is not complete", f"stage {meta.get('pipeline_stage')}"))
    if int(meta.get("row_count") or -1) != len(df):
        out.append(Finding(FAIL, "row_count", f".meta.json {meta.get('row_count')}, file {len(df)}"))
    if meta.get("corpus_max_gazette_date") != str(pd.to_datetime(df["gazette_date"]).max().date()):
        out.append(Finding(FAIL, "corpus_max_gazette_date", "does not match the file"))
    for key in ("dataset_version", "schema_version", "build_timestamp_utc", "git_sha",
                "redaction_method_version", "boilerplate_method_version",
                "job_family_prompt_version", "poppler_version"):
        if meta.get(key) in (None, "", "unknown"):
            out.append(Finding(FAIL, "metadata value absent", key))
    version = lambda m: tuple(int(x) for x in m["dataset_version"].split("."))
    if version(meta) < version(prev_meta):
        out.append(Finding(FAIL, "dataset_version goes back",
                           f"{prev_meta['dataset_version']} to {meta['dataset_version']}"))
    if schema != prev_schema and meta.get("schema_version") == prev_meta.get("schema_version", "1"):
        out.append(Finding(FAIL, "columns changed without a new schema_version",
                           ", ".join(sorted({c for c, _ in set(schema) ^ set(prev_schema)})) or "order"))
    return out


def check_identity(df, prev) -> list:
    out = []
    bad = df.loc[~df["vacancy_no"].astype(str).str.fullmatch(r"VN-\d+"), "vacancy_no"]
    if len(bad):
        out.append(Finding(FAIL, "malformed vacancy_no", f"{len(bad)} rows"))
    dup = df.loc[df["vacancy_no"].duplicated(), "vacancy_no"]
    if len(dup):
        out.append(Finding(FAIL, "duplicate vacancy_no", f"{len(dup)}: {_examples(dup)}"))
    lost = set(prev["vacancy_no"]) - set(df["vacancy_no"])
    if lost:
        out.append(Finding(FAIL, "notices of the public release are missing",
                           f"{len(lost)}: {_examples(lost)}"))
    m = prev[["vacancy_no", "first_gazetted_date"]].merge(
        df[["vacancy_no", "first_gazetted_date"]].drop_duplicates("vacancy_no"), on="vacancy_no")
    moved = m.loc[m["first_gazetted_date_x"].astype(str) != m["first_gazetted_date_y"].astype(str), "vacancy_no"]
    if len(moved):
        out.append(Finding(FAIL, "first_gazetted_date changed", f"{len(moved)}: {_examples(moved)}"))
    return out


def check_coverage(df, prev, manifest, parse_log, bounds, today: date) -> list:
    out = []
    end, prev_end = (pd.to_datetime(x["gazette_date"]).max().date() for x in (df, prev))
    if end < prev_end:
        out.append(Finding(FAIL, "coverage goes back", f"{prev_end} to {end}"))

    parsed = set(parse_log.loc[parse_log["status"] == "parsed", "filename"])
    held = manifest[manifest["status"] == "downloaded"]
    weekly = held[held["gazette_type"].isin(["weekly_vacancy", "weekly_old"])]
    weekly_dates = set(weekly.loc[weekly["filename"].isin(parsed), "gazette_date"])
    d = prev_end - timedelta(days=28)
    while d < today:
        if d.weekday() == 3 and not is_christmas(d) and str(d) not in weekly_dates \
                and str(d) not in bounds["known_absent_weekly"]:
            # An issue can be uploaded a day or two late, so the newest one only warns.
            late = (today - d).days <= 6
            out.append(Finding(WARN if late else FAIL, "no weekly issue for a Thursday", str(d)))
        d += timedelta(days=1)

    waiting = held[(held["gazette_type"] != "weekly_outcome") & ~held["filename"].isin(parsed)]
    if len(waiting):
        out.append(Finding(FAIL, "issues held but not parsed", ", ".join(waiting["gazette_date"][:5])))
    errors = manifest[manifest["status"] == "error"]
    if len(errors):
        out.append(Finding(WARN, "retrieval failed, to be tried again", ", ".join(
            f"{r.gazette_date} {r.gazette_type}" for r in errors.head(10).itertuples())))

    new = len(set(df["vacancy_no"]) - set(prev["vacancy_no"]))
    weeks = max(1.0, (end - prev_end).days / 7)
    if new > bounds["max_new_notices_per_week"] * weeks:
        out.append(Finding(FAIL, "too many new notices", f"{new:,} in {weeks:.0f} week(s)"))
    if not new:
        out.append(Finding(WARN, "no new notice", f"coverage ends {end}"))
    return out


def check_values(df, prev, meta, prev_meta, bounds) -> tuple:
    """Compare notices that both files took from the same PDF. Returns (findings, counts)."""
    out, counts = [], {}
    cols = [c for c in STABLE + ["job_family"] if c in df and c in prev]
    m = prev[["vacancy_no", "gazette_pdf_sha256"] + cols].merge(
        df[["vacancy_no", "gazette_pdf_sha256"] + cols].drop_duplicates("vacancy_no"),
        on=["vacancy_no", "gazette_pdf_sha256"], suffixes=("_a", "_b"))
    same_version = meta["dataset_version"] == prev_meta["dataset_version"]
    for c in cols:
        a, b = m[f"{c}_a"], m[f"{c}_b"]
        changed = (a.astype(object) != b.astype(object)) & ~(a.isna() & b.isna())
        counts[c] = int(changed.sum())
        limit = bounds["max_changed_pct_same_version" if same_version or c == "job_family"
                       else "max_changed_pct_new_version"]
        if len(m) and 100 * counts[c] / len(m) > limit:
            out.append(Finding(FAIL, f"{c} changed in too many notices",
                               f"{counts[c]:,} of {len(m):,}, limit {limit}%"))
    n = int(df["description"].isna().sum())
    if n > bounds["max_null_descriptions"]:
        out.append(Finding(FAIL, "notices without a description", f"{n}. A full reparse restores "
                           "descriptions that the parser before 1.11.0 lost"))
    n = int(df["job_family"].isna().sum())
    if n:
        out.append(Finding(FAIL if n > bounds["max_unclassified"] else WARN,
                           "notices not classified yet", f"{n:,}. The next run continues"))
    return out, counts


def evaluate(df, prev, meta, prev_meta, schema, prev_schema, manifest, parse_log,
             bounds, today: date) -> tuple:
    """Return (findings, changed-value counts)."""
    findings = []
    def section(label, found):
        validation._report(label, found, findings)
    print("=== RELEASE CHECK ===")
    section("metadata and columns", check_metadata(df, meta, prev_meta, schema, prev_schema))
    section("identifiers", check_identity(df, prev))
    section("coverage", check_coverage(df, prev, manifest, parse_log, bounds, today))
    values, counts = check_values(df, prev, meta, prev_meta, bounds)
    section("values", values)
    section("contact details", validation.check_contact_details(df, {}))
    section("independent contact check", validation.check_contacts_independently(df, {}))
    return findings, counts


def main() -> int:
    df, prev = (pd.read_parquet(d / PARQUET) for d in (RELEASE, PREVIOUS))
    meta, prev_meta = (json.loads((d / META).read_text()) for d in (RELEASE, PREVIOUS))
    schema, prev_schema = (
        [(f.name, str(f.type)) for f in pq.read_schema(d / PARQUET)] for d in (RELEASE, PREVIOUS))
    findings, counts = evaluate(
        df, prev, meta, prev_meta, schema, prev_schema,
        pd.read_csv("data/manifest.csv", dtype=str, keep_default_na=False),
        pd.read_csv("data/parse_log.csv"),
        validation.load_expectations()["release_check"], date.today())

    verdict = "withheld" if validation.has_fail(findings) else "pass"
    report = {
        "verdict": verdict,
        "parquet_sha256": release_io._sha256_file(RELEASE / PARQUET),
        "previous_sha256": release_io._sha256_file(PREVIOUS / PARQUET),
        "dataset_version": [prev_meta["dataset_version"], meta["dataset_version"]],
        "rows": [len(prev), len(df)],
        "coverage_end": [prev_meta["corpus_max_gazette_date"], meta["corpus_max_gazette_date"]],
        "new_notices": len(set(df["vacancy_no"]) - set(prev["vacancy_no"])),
        "changed_values_same_pdf": counts,
        "null_descriptions": int(df["description"].isna().sum()),
        "findings": [f._asdict() for f in findings],
    }
    REPORT.write_text(json.dumps(report, indent=2) + "\n")

    lines = [f"## Release check: {verdict}", "", "| | Public | This build |", "|---|---|---|"]
    for label in ("dataset_version", "rows", "coverage_end"):
        lines.append(f"| {label} | {report[label][0]} | {report[label][1]} |")
    lines += ["", f"New notices: {report['new_notices']:,}. Changed values, same PDF: "
              + ", ".join(f"{c} {n:,}" for c, n in counts.items()), ""]
    lines += [f"- **{f.severity}** {f.label}: {f.detail}" for f in findings]
    print("\n" + "\n".join(lines))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    return 0 if verdict == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
