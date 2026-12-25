#!/usr/bin/env python3
"""
correct_snapshots.py — Redact again the dated public copies of releases before 1.11.0.

Those copies come from the earlier redaction, which left contact details in the text.
docs/proposal-snapshot-correction.md has the reasons. Runs only through the manual workflow
.github/workflows/correct_snapshots.yml. Each command handles one copy after the other and
can be repeated: it continues with what is not done yet.

  check      Download each copy, redact it and check the result. Writes nothing to R2.
  publish    The same. Then save the original in the private bucket and publish the
             corrected copy as snapshots/aps_gazette_vacancies-YYYYMMDD-r1.*. Removes nothing.
  withdraw   Mark the original's .meta.json as withdrawn and delete the original parquet from
             the public bucket. Only if the private original and the public corrected copy
             were both read back and have the expected SHA-256.

This is the only code in the repository that deletes anything from R2. It deletes one kind of
object: the public parquet of a dated copy that has no redaction_method_version.

Nothing except contact details changes. Every other column is carried over as it is. Output
has counts, column names and vacancy numbers, never text.
"""

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import r2_sync
import redaction
import validation

STEM     = "snapshots/aps_gazette_vacancies-"
ARCHIVE  = "withdrawn/public-snapshots/"           # in the private bucket
REVISION = "1"
REASON   = ("The earlier redaction left contact details in the text. "
            "The corrected copy has the same notices.")
# Reviewed on 2026-12-26: a list of position numbers. The earlier redaction replaced part of one
# number, so the next one stands beside a mark. Only this text of this notice is left out of the check.
REVIEWED = {"VN-0717728": re.compile(r"\(\d\d\[phone redacted\], \d{8}\)")}
TEXT     = redaction.FREE_TEXT_COLUMNS + redaction.FIELD_COLUMNS


# ── One file ──────────────────────────────────────────────────────────────────

def correct(source: Path, target: Path, extra: dict) -> dict:
    """Write a redacted copy of `source`. Returns the changed rows by column."""
    table = pq.read_table(source)
    columns = [c for c in TEXT if c in table.column_names]
    df = table.select(columns).to_pandas()
    changed = redaction.redact_frame(df)
    for c in columns:
        if changed[c]:
            i = table.schema.get_field_index(c)
            table = table.set_column(i, table.schema.field(i),
                                     pa.array(df[c], type=table.schema.field(i).type, from_pandas=True))
    table = table.replace_schema_metadata({
        **(table.schema.metadata or {}),
        **{f"aps_gazette:{k}".encode(): v.encode() for k, v in extra.items()}})
    pq.write_table(table, target)
    return changed


def problems(source: Path, target: Path, rows: int) -> list:
    """Compare the files as written. An empty list means that the corrected copy is good."""
    old, new = pq.read_table(source), pq.read_table(target)
    if not new.schema.equals(old.schema):
        return ["the columns or their types differ"]
    if not old.num_rows == new.num_rows == rows:
        return [f"rows: {old.num_rows:,} in the original, {new.num_rows:,} corrected, {rows:,} in the .meta.json"]
    if "description_clean" not in new.column_names:
        return ["no description_clean, so the contact checks cannot run"]
    found = []
    for c in old.column_names:
        if old[c].equals(new[c]):
            continue
        if c not in TEXT:
            found.append(f"{c} changed")
            continue
        n = sum(a != b and not (b is None or "redacted]" in b)
                for a, b in zip(old[c].to_pylist(), new[c].to_pylist()))
        if n:
            found.append(f"{c}: {n:,} values changed without a redaction mark")
    df = new.select(["vacancy_no"] + [c for c in TEXT if c in new.column_names]).to_pandas()
    for c in redaction.FREE_TEXT_COLUMNS:
        if c in df:
            df[c] = [REVIEWED[vn].sub("()", v) if vn in REVIEWED and v else v for vn, v in zip(df["vacancy_no"], df[c])]
    found += [f"{f.label}: {f.detail}" for check in
              (validation.check_contact_details, validation.check_contacts_independently)
              for f in check(df, {})]
    again = redaction.redact_frame(df.drop(columns="vacancy_no"))
    found += [f"{c}: a second redaction changes {n:,} rows" for c, n in again.items() if n]
    return found


# ── R2 ────────────────────────────────────────────────────────────────────────

def remote_sha256(s3, bucket: str, key: str) -> str | None:
    """Read an object back and hash its bytes. None if it does not exist."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    except Exception as e:
        if r2_sync._error_code(e) in ("404", "NoSuchKey"):
            return None
        raise
    h = hashlib.sha256()
    for chunk in iter(lambda: body.read(1 << 20), b""):
        h.update(chunk)
    return h.hexdigest()


def _meta(s3, bucket: str, key: str) -> dict | None:
    body, _ = r2_sync._read(s3, bucket, key)
    return json.loads(body) if body else None


def parquet_sha(meta: dict) -> str:
    return next(f["sha256"] for f in meta["files"] if f["key"].endswith(".parquet"))


def affected(s3, bucket: str, only: str = "") -> list:
    """[(day, .meta.json)] of the dated copies from the earlier redaction, oldest first."""
    found = []
    for key in r2_sync._list_keys(s3, bucket, STEM):
        m = re.fullmatch(re.escape(STEM) + r"(\d{8})\.meta\.json", key)
        if m and only in ("", m[1]):
            meta = _meta(s3, bucket, key)
            if "redaction_method_version" not in meta:
                found.append((m[1], meta))
    if only and not found:
        r2_sync._stop(f"No dated copy of {only} from the earlier redaction.")
    return sorted(found, key=lambda x: x[0])


def corrected_is_public(s3, bucket: str, day: str, original: str) -> bool:
    meta = _meta(s3, bucket, f"{STEM}{day}-r1.meta.json")
    return bool(meta) and meta["original_sha256"] == original \
        and remote_sha256(s3, bucket, f"{STEM}{day}-r1.parquet") == parquet_sha(meta)


def _put_once(s3, bucket: str, path: Path, key: str, sha: str) -> str | None:
    """Upload and read back. Never replaces an object with other bytes. Returns a problem."""
    there = remote_sha256(s3, bucket, key)
    if there is None:
        r2_sync._push_one(s3, bucket, str(path), key, False)
        there = remote_sha256(s3, bucket, key)
    return None if there == sha else f"{key} has other bytes than expected"


def handle(day: str, meta: dict, write: bool) -> tuple:
    """check and publish for one copy. Returns (state, changed rows by column, problems)."""
    pub, pub_bucket = r2_sync._public()
    original = parquet_sha(meta)
    if meta.get("status") == "withdrawn":
        return "withdrawn before", {}, []
    if write and corrected_is_public(pub, pub_bucket, day, original):
        return "published before", {}, []
    with tempfile.TemporaryDirectory() as folder:
        source, target = Path(folder, "original.parquet"), Path(folder, f"aps_gazette_vacancies-{day}-r1.parquet")
        pub.download_file(Bucket=pub_bucket, Key=f"{STEM}{day}.parquet", Filename=str(source))
        if r2_sync._sha256_file(source) != original:
            return "stopped", {}, ["the public parquet does not match its .meta.json"]
        extra = {"redaction_revision": REVISION,
                 "redaction_method_version": redaction.REDACTION_METHOD_VERSION,
                 "corrected_at_utc": datetime.now(timezone.utc).isoformat(),
                 "original_sha256": original}
        changed = correct(source, target, extra)
        bad = problems(source, target, int(meta["row_count"]))
        if bad or not write:
            return ("stopped" if bad else "good"), changed, bad

        prv, prv_bucket = r2_sync._private()
        r2_sync._require_lock(prv, prv_bucket)
        original_meta, _ = r2_sync._read(pub, pub_bucket, f"{STEM}{day}.meta.json")
        side = Path(folder, "original.meta.json")
        side.write_bytes(original_meta)
        name = f"{ARCHIVE}aps_gazette_vacancies-{day}"
        bad = [p for p in (
            _put_once(prv, prv_bucket, source, f"{name}.parquet", original),
            _put_once(prv, prv_bucket, side, f"{name}.meta.json", r2_sync._sha256_file(side))) if p]
        if bad:
            return "stopped", changed, bad

        # The .meta.json goes last. A parquet without one is from a run that stopped, and
        # it can be replaced: corrected_is_public() did not accept it.
        sha = r2_sync._sha256_file(target)
        new_meta = {**{k: v for k, v in meta.items() if k != "files"}, **extra,
                    "files": [{"key": target.name, "bytes": target.stat().st_size, "sha256": sha}]}
        new_side = Path(folder, f"aps_gazette_vacancies-{day}-r1.meta.json")
        new_side.write_text(json.dumps(new_meta, indent=2) + "\n")
        for path in (target, new_side):
            r2_sync._push_one(pub, pub_bucket, str(path), f"snapshots/{path.name}", False)
        if not corrected_is_public(pub, pub_bucket, day, original):
            return "stopped", changed, ["the published copy does not have the expected SHA-256"]
    return "published", changed, []


def withdraw(day: str, meta: dict) -> tuple:
    pub, pub_bucket = r2_sync._public()
    prv, prv_bucket = r2_sync._private()
    r2_sync._require_lock(prv, prv_bucket)
    original, old_key = parquet_sha(meta), f"{STEM}{day}.parquet"
    if meta.get("status") == "withdrawn" and r2_sync._etag(pub, pub_bucket, old_key) is None:
        return "withdrawn before", {}, []
    name = f"{ARCHIVE}aps_gazette_vacancies-{day}"
    bad = []
    if remote_sha256(prv, prv_bucket, f"{name}.parquet") != original:
        bad.append("the private copy of the original is absent or different")
    kept = _meta(prv, prv_bucket, f"{name}.meta.json")
    if not kept or parquet_sha(kept) != original:
        bad.append("the private copy of the original .meta.json is absent or different")
    if not corrected_is_public(pub, pub_bucket, day, original):
        bad.append("the corrected copy is not public or is different")
    if bad:
        return "stopped", {}, bad
    # The mark goes first, so that a missing file always has an explanation. row_count
    # stays: r2_sync.check_publish_guard reads it.
    marked = {**meta, "status": "withdrawn", "withdrawn_reason": REASON,
              "replaced_by": f"aps_gazette_vacancies-{day}-r1.parquet"}
    pub.put_object(Bucket=pub_bucket, Key=f"{STEM}{day}.meta.json",
                   Body=(json.dumps(marked, indent=2) + "\n").encode())
    pub.delete_object(Bucket=pub_bucket, Key=old_key)
    if r2_sync._etag(pub, pub_bucket, old_key) is not None:
        return "stopped", {}, ["the original is still public after the deletion"]
    return "withdrawn", {}, []


def main(command: str, only: str = "") -> int:
    if only and not re.fullmatch(r"\d{8}", only):
        r2_sync._stop("Give a date such as 20260706.")
    if command != "check":
        r2_sync._require_production()
        r2_sync._require_lock(*r2_sync._private())
    lines, failed = [f"## Dated copies: {command}", "", "| Copy | Result | Changed rows |", "|---|---|---|"], 0
    for day, meta in affected(*r2_sync._public(), only):
        state, changed, bad = withdraw(day, meta) if command == "withdraw" else handle(day, meta, command == "publish")
        failed += bool(bad)
        counts = ", ".join(f"{c} {n:,}" for c, n in changed.items() if n)
        lines.append(f"| {day} | {state} | {counts} |")
        print(f"{day}: {state}. {counts}", flush=True)
        for b in bad:
            lines.append(f"| {day} | **{b}** | |")
            print(f"  - {b}", flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    print(f"\n{failed} stopped." if failed else "\nAll good.")
    return 1 if failed else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Correct the dated public copies. See the docstring.")
    parser.add_argument("command", choices=["check", "publish", "withdraw"])
    parser.add_argument("--date", default="", help="one copy only, as YYYYMMDD")
    args = parser.parse_args()
    sys.exit(main(args.command, args.date))
