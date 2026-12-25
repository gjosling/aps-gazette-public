#!/usr/bin/env python3
"""
r2_sync.py — The only code that reads or writes the production state in Cloudflare R2.

Private R2 holds the authoritative state: the manifest, hash ledger, parse log, raw
parquet, job family classifications, record of paid classification batches, and the PDF
archive. The files in a local data/ folder are copies. Production is the GitHub Actions
workflow: every command that writes to R2 refuses to run anywhere else, and needs the lock.

Order in a run (.github/workflows/update_dataset.yml):

  lock              Take locks/production.json. One run writes at a time, whatever starts it.
  pull              R2 → local state. Records the version (ETag) of each object.
  reconcile         Compare manifest and pdfs/. A PDF that R2 holds is never requested from
                    the source again; one that R2 lost is. Restores to data/pdfs/ the PDFs
                    that still need parsing, or all of them with --all (full reparse).
  push-pdfs         Archive new PDFs under pdfs/ and record their hashes in the ledger.
  push-state        Save state so that the next run resumes from it. Refuses if another
                    writer changed an object since pull, or if the state would shrink.
  previous          Fetch the current public release, for 10_check_release.py.
  store-candidate   Save the built release and its check report in the private bucket.
  fetch-candidate   Restore a stored candidate, to publish exactly what was reviewed.
  publish           Copy the release to the public bucket. Refuses a release that
                    10_check_release.py did not pass, and one that would lose rows.
  unlock            Release the lock.

Read-only from any computer: pull, previous, fetch-candidate, status, and --dry-run.
hash-pdfs is local only and never touches R2.

SAFETY: this script never deletes anything from R2. Only correct_snapshots.py does, for the
dated public copies from the earlier redaction.

Dated copies of the state (private) and of each published release (public) are kept under
snapshots/<name>-YYYYMMDD.<ext>. A second run on the same UTC day overwrites that day's.

Required environment variables:
    R2_ACCOUNT_ID
    R2_PRIVATE_ACCESS_KEY_ID, R2_PRIVATE_SECRET_ACCESS_KEY, R2_PRIVATE_BUCKET
    R2_PUBLIC_ACCESS_KEY_ID,  R2_PUBLIC_SECRET_ACCESS_KEY,  R2_PUBLIC_BUCKET
"""

import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pandas as pd
from boto3.s3.transfer import TransferConfig
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pdf_ledger

load_dotenv()

# State: (name in R2, local path). Uploaded in this order: rows before the log that says
# they are parsed, so a stop in between makes 02_parse.py parse those PDFs again and
# replace the rows. The other order would lose them without a sign.
STATE = [
    ("gazette_vacancies_raw.parquet",      "data/gazette_vacancies_raw.parquet"),
    ("parse_log.csv",                      "data/parse_log.csv"),
    ("pdf_hashes.csv",                     "data/pdf_hashes.csv"),
    ("manifest.csv",                       "data/manifest.csv"),
    ("job_family_classifications.parquet", "data/job_family_classifications.parquet"),
    ("job_family_batches.json",            "data/job_family_batches.json"),
]
GROUPS = {
    "acquisition":    ["pdf_hashes.csv", "manifest.csv"],
    "classification": ["job_family_classifications.parquet", "job_family_batches.json"],
    "all":            [name for name, _ in STATE],
}
ETAGS_PATH = Path("data/r2_state_etags.json")   # version of each object at the last pull
LOCK_KEY   = "locks/production.json"
LOCK_HOURS = 6      # longest possible job on a GitHub runner; older locks are abandoned

RELEASE_FILES = ["aps_gazette_vacancies.parquet", "aps_gazette_vacancies.csv.gz",
                 "aps_gazette_vacancies.meta.json"]
RELEASE_DIR   = Path("data/release")
PREVIOUS_DIR  = Path("data/previous")
CHECK_REPORT  = Path("data/release_check.json")

# Push public: (local_path, r2_key)
PUSH_PUBLIC = [
    ("data/release/aps_gazette_vacancies.parquet",   "gazette/aps_gazette_vacancies.parquet"),
    ("data/release/aps_gazette_vacancies.csv.gz",    "gazette/aps_gazette_vacancies.csv.gz"),
    ("data/release/aps_gazette_vacancies.meta.json", "gazette/aps_gazette_vacancies.meta.json"),
    ("data/agency_lineage.csv",                      "gazette/agency_lineage.csv"),
    ("docs/CHANGELOG.md",                            "gazette/CHANGELOG.md"),
]

# Multipart threshold: boto3 default is 8 MB.
TRANSFER_CFG = TransferConfig(multipart_threshold=8 * 1024 * 1024)


def _check_env(*vars: str) -> None:
    missing = [v for v in vars if not os.environ.get(v)]
    if missing:
        for v in missing:
            print(f"Missing required environment variable: {v}", file=sys.stderr)
        sys.exit(1)


def _s3_client(key_id_var: str, secret_var: str):
    return boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ[key_id_var],
        aws_secret_access_key=os.environ[secret_var],
        region_name="auto",
    )


def _pull_one(s3, bucket: str, r2_key: str, local: str, dry_run: bool) -> str:
    dest = Path(local)
    if dry_run:
        return f"would pull: {r2_key} → {local}"
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(Bucket=bucket, Key=r2_key, Filename=str(dest))
        size_mb = dest.stat().st_size / 1e6
        return f"pulled ({size_mb:.1f} MB): {r2_key}"
    except s3.exceptions.ClientError as e:
        code = e.response["Error"]["Code"]
        if code in ("404", "NoSuchKey"):
            return f"skip (not in R2): {r2_key}"
        raise


def _sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    """Stream the file in 1 MiB chunks and return its hex SHA-256."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def _md5_file(path: Path, chunk_size: int = 1 << 20) -> str:
    """Stream the file and return its hex MD5 — comparable to a non-multipart ETag."""
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def _remote_meta(s3, bucket: str, key: str) -> tuple:
    """Return (sha256 stamp or None, ETag or None, ContentType or None) for a key."""
    try:
        h = s3.head_object(Bucket=bucket, Key=key)
        return (h.get("Metadata", {}).get("sha256"),
                h.get("ETag", "").strip('"'),
                h.get("ContentType"))
    except Exception:
        return None, None, None


def _push_one(s3, bucket: str, local: str, r2_key: str, dry_run: bool,
              local_hash: str | None = None) -> str:
    p = Path(local)
    if not p.exists():
        return f"SKIP (not found locally): {local}"

    local_size = p.stat().st_size
    local_hash = local_hash or _sha256_file(p)
    remote_hash, remote_etag, remote_ctype = _remote_meta(s3, bucket, r2_key)

    if remote_hash == local_hash:
        return f"skip (unchanged, {local_size / 1e6:.1f} MB): {r2_key}"

    # Already-archived-but-unstamped: an object uploaded before this script stamped
    # sha256 has no metadata to compare, so the check above cannot recognise it and a
    # naive fallthrough re-uploads the whole file to add one metadata key. When the
    # remote ETag is a plain (non-multipart) MD5 that equals the local file's, the
    # bytes are already identical and only the stamp is missing — copy the object onto
    # itself with REPLACE to write the metadata, transferring nothing. This is what
    # brings the pre-stamping PDF archive up to full coverage.
    if remote_etag and "-" not in remote_etag and remote_etag == _md5_file(p):
        if dry_run:
            return f"would stamp in place (no transfer): {r2_key}"
        extra = {"Metadata": {"sha256": local_hash}, "MetadataDirective": "REPLACE"}
        if remote_ctype:
            extra["ContentType"] = remote_ctype
        s3.copy_object(Bucket=bucket, Key=r2_key,
                       CopySource={"Bucket": bucket, "Key": r2_key}, **extra)
        return f"stamped in place (no transfer): {r2_key}"

    mb = local_size / 1e6
    if dry_run:
        return f"would push ({mb:.1f} MB): {local} → {r2_key}"

    s3.upload_file(
        Filename=str(p), Bucket=bucket, Key=r2_key, Config=TRANSFER_CFG,
        ExtraArgs={"Metadata": {"sha256": local_hash}},
    )
    return f"pushed ({mb:.1f} MB): {r2_key}"


# ── Who may write ─────────────────────────────────────────────────────────────

def _run_id() -> str:
    return f"{os.environ.get('GITHUB_RUN_ID', 'local')}-{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"


def _stop(message: str):
    print(f"\n{message}", file=sys.stderr)
    sys.exit(1)


def _require_production(dry_run: bool = False) -> None:
    if not dry_run and os.environ.get("GITHUB_ACTIONS") != "true":
        _stop("Refused: only the GitHub Actions workflow writes to R2. See CLAUDE.md.")


def _private():
    _check_env("R2_ACCOUNT_ID",
               "R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY", "R2_PRIVATE_BUCKET")
    return (_s3_client("R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY"),
            os.environ["R2_PRIVATE_BUCKET"])


def _public():
    _check_env("R2_ACCOUNT_ID",
               "R2_PUBLIC_ACCESS_KEY_ID", "R2_PUBLIC_SECRET_ACCESS_KEY", "R2_PUBLIC_BUCKET")
    return (_s3_client("R2_PUBLIC_ACCESS_KEY_ID", "R2_PUBLIC_SECRET_ACCESS_KEY"),
            os.environ["R2_PUBLIC_BUCKET"])


def _error_code(e: Exception) -> str:
    return str(getattr(e, "response", {}).get("Error", {}).get("Code", ""))


def _read(s3, bucket: str, key: str) -> tuple:
    """Return (body, ETag), or (None, None) if the object does not exist."""
    try:
        r = s3.get_object(Bucket=bucket, Key=key)
        return r["Body"].read(), r["ETag"].strip('"')
    except Exception as e:
        if _error_code(e) in ("404", "NoSuchKey"):
            return None, None
        raise


def _etag(s3, bucket: str, key: str) -> str | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ETag"].strip('"')
    except Exception as e:
        if _error_code(e) in ("404", "NoSuchKey"):
            return None
        raise


def lock() -> None:
    """Take the production lock, or stop. The write is conditional, so of two runs that
    try at the same moment only one succeeds. A crashed run's lock expires."""
    _require_production()
    s3, bucket = _private()
    now = datetime.now(timezone.utc)
    body, etag = _read(s3, bucket, LOCK_KEY)
    condition = {"IfNoneMatch": "*"}
    if body is not None:
        held = json.loads(body)
        if held.get("state") == "held" and held["run"] != _run_id() \
                and datetime.fromisoformat(held["expires"]) > now:
            _stop(f"Refused: run {held['run']} holds the production lock until {held['expires']}.")
        condition = {"IfMatch": etag}
    new = {"state": "held", "run": _run_id(), "since": now.isoformat(),
           "expires": (now + timedelta(hours=LOCK_HOURS)).isoformat()}
    try:
        s3.put_object(Bucket=bucket, Key=LOCK_KEY, Body=json.dumps(new).encode(), **condition)
    except Exception as e:
        if _error_code(e) in ("412", "PreconditionFailed", "409", "ConditionalRequestConflict"):
            _stop("Refused: another run took the production lock at the same moment.")
        raise
    print(f"Lock taken by run {new['run']}.")


def unlock() -> None:
    _require_production()
    s3, bucket = _private()
    body, etag = _read(s3, bucket, LOCK_KEY)
    if body is None or json.loads(body).get("run") != _run_id():
        print("This run does not hold the lock. Nothing to release.")
        return
    s3.put_object(Bucket=bucket, Key=LOCK_KEY, IfMatch=etag,
                  Body=json.dumps({"state": "released", "run": _run_id()}).encode())
    print("Lock released.")


def _require_lock(s3, bucket: str) -> None:
    body, _ = _read(s3, bucket, LOCK_KEY)
    held = json.loads(body) if body else {}
    if held.get("state") != "held" or held.get("run") != _run_id():
        _stop("Refused: this run does not hold the production lock.")


# ── State ─────────────────────────────────────────────────────────────────────

def pull(dry_run: bool = False) -> None:
    s3, bucket = _private()
    etags = {}
    for name, local in STATE:
        etags[name] = _etag(s3, bucket, name)
        if etags[name] is None:
            print(f"  skip (not in R2): {name}")
            continue
        print(f"  {_pull_one(s3, bucket, name, local, dry_run)}")
        if not dry_run and _etag(s3, bucket, name) != etags[name]:
            _stop(f"{name} changed in R2 during the download. Run again.")
    if not dry_run:
        ETAGS_PATH.write_text(json.dumps(etags, indent=2) + "\n")
    print("\nPull complete.")


def _keys(path: Path, name: str) -> set | dict:
    """What a state file must not lose: a set of keys, or {key: count}."""
    if name == "manifest.csv":
        d = pd.read_csv(path, dtype=str, keep_default_na=False)
        return set(d.loc[d["status"] == "downloaded", "filename"])
    if name == "parse_log.csv":
        d = pd.read_csv(path)
        d = d[d["status"] == "parsed"]
        return dict(zip(d["filename"], d["record_count"].astype(int)))
    if name == "pdf_hashes.csv":
        return set(pd.read_csv(path)["filename"])
    if name == "job_family_classifications.parquet":
        d = pd.read_parquet(path, columns=["gazette_id", "vacancy_no", "job_family"])
        d = d[d["job_family"].notna()]
        return set(d["gazette_id"].astype(str) + "||" + d["vacancy_no"].astype(str))
    if name == "job_family_batches.json":
        return {b["id"] for b in json.loads(Path(path).read_text()) if b.get("id")}
    return set()


def check_state_guard(s3, bucket: str, names: list) -> list:
    """Failures that mean the local state must not replace the state in R2."""
    failures = []
    etags = json.loads(ETAGS_PATH.read_text()) if ETAGS_PATH.exists() else None
    if etags is None:
        return ["no record of a pull: the local state has no known origin"]
    local = dict((n, Path(p)) for n, p in STATE)
    for name in names:
        if not local[name].exists():
            if etags.get(name):
                failures.append(f"{name} is in R2 but not here")
            continue
        if _etag(s3, bucket, name) != etags.get(name):
            failures.append(f"{name} was changed in R2 by another writer after this run pulled it")
            continue
        if etags.get(name) is None or name == "gazette_vacancies_raw.parquet":
            continue
        remote_file = Path(f"data/.remote-{name}")
        try:
            s3.download_file(Bucket=bucket, Key=name, Filename=str(remote_file))
            old, new = _keys(remote_file, name), _keys(local[name], name)
        finally:
            remote_file.unlink(missing_ok=True)
        lost = set(old) - set(new)
        if isinstance(old, dict):
            lost |= {k for k in old if new.get(k, 0) < old[k]}
        if lost:
            failures.append(f"{name} would lose {len(lost):,} entries, e.g. {sorted(lost)[0]}")
    # The raw parquet is checked through the log: validation.py --raw proves that the two
    # agree, and the log may not lose a PDF or a notice.
    if "gazette_vacancies_raw.parquet" in names and local["gazette_vacancies_raw.parquet"].exists():
        import pyarrow.parquet as pq
        rows = pq.ParquetFile(local["gazette_vacancies_raw.parquet"]).metadata.num_rows
        logged = sum(_keys(local["parse_log.csv"], "parse_log.csv").values())
        if rows != logged:
            failures.append(f"raw parquet has {rows:,} rows but the parse log counts {logged:,}")
    return failures


def push_state(group: str = "all", dry_run: bool = False) -> None:
    _require_production(dry_run)
    s3, bucket = _private()
    if not dry_run:
        _require_lock(s3, bucket)
    names = GROUPS[group]
    failures = check_state_guard(s3, bucket, names)
    for f in failures:
        print(f"  - {f}")
    if failures and not dry_run:
        _stop("State not saved. R2 is unchanged.")
    etags = json.loads(ETAGS_PATH.read_text()) if ETAGS_PATH.exists() else {}
    day = datetime.now(timezone.utc).strftime("%Y%m%d")
    for name, local in STATE:
        if name not in names or not Path(local).exists():
            continue
        print(f"  [private] {_push_one(s3, bucket, local, name, dry_run)}")
        if not dry_run:
            etags[name] = _etag(s3, bucket, name)
            ETAGS_PATH.write_text(json.dumps(etags, indent=2) + "\n")
        if group == "all":
            stem, ext = name.split(".", 1)
            print(f"  [private] {_push_one(s3, bucket, local, f'snapshots/{stem}-{day}.{ext}', dry_run)}")
    print("\nState saved." if not dry_run else "\nDry run complete.")


# ── Archive and manifest ──────────────────────────────────────────────────────

_PDF_RE = re.compile(r"^(PS\d+) (Weekly|Daily) Gazette \w+ (?:\((Vacancy|Outcome) Notices\) )? ?- "
                     r"(\d{2}) (\w+) (\d{4})\.pdf$")


def describe_pdf(filename: str) -> dict | None:
    """Manifest fields from an APSC file name, or None if it does not follow the pattern."""
    m = _PDF_RE.match(filename)
    if not m or m.group(5) not in _MONTHS:
        return None
    kind = ("daily" if m.group(2) == "Daily" else
            {"Vacancy": "weekly_vacancy", "Outcome": "weekly_outcome", None: "weekly_old"}[m.group(3)])
    return {"gazette_date": f"{m.group(6)}-{_MONTHS[m.group(5)]:02d}-{m.group(4)}",
            "gazette_id": m.group(1), "gazette_type": kind, "filename": filename,
            "url": "https://s3-ap-southeast-2.amazonaws.com/apsc.gazette/" + filename.replace(" ", "+"),
            "status": "downloaded"}


def reconcile_manifest(rows: list, archived: set) -> tuple:
    """Return (rows, notes): the manifest corrected to what the archive really holds.

    - A PDF in R2 that no row names, from a run that stopped before it saved the
      manifest, is recorded as downloaded. The other types expected for that date get an
      error row, so that 01_download.py still looks for them.
    - A row whose PDF is not in R2 becomes an error row, so that it is fetched again.
    """
    notes, table = [], {(r["gazette_date"], r["gazette_type"]): dict(r) for r in rows}
    for r in table.values():
        if r["status"] == "downloaded" and r["filename"] not in archived:
            r["status"] = "error"
            notes.append(f"not in R2, to be fetched again: {r['filename']}")
    named = {r["filename"] for r in rows}
    for filename in sorted(archived - named):
        new = describe_pdf(filename)
        if new is None:
            notes.append(f"in R2 with an unknown name, ignored: {filename}")
            continue
        day, key = new["gazette_date"], (new["gazette_date"], new["gazette_type"])
        if table.get(key, {}).get("status") == "downloaded":
            continue      # a second copy under another PS number
        first = not any(k[0] == day and r["status"] == "downloaded" for k, r in table.items())
        table.pop((day, "none"), None)
        table[key] = new
        notes.append(f"already in R2, not requested again: {filename}")
        if first:
            expected = ["daily"] + (["weekly_vacancy", "weekly_outcome"]
                                    if date.fromisoformat(day).weekday() == 3 else [])
            for kind in expected:
                table.setdefault((day, kind), {**new, "gazette_id": "", "gazette_type": kind,
                                               "filename": "", "url": "", "status": "error"})
    return sorted(table.values(), key=lambda r: (r["gazette_date"], r["gazette_type"])), notes


def reconcile(everything: bool = False, dry_run: bool = False) -> None:
    s3, bucket = _private()
    archived = {k[len("pdfs/"):] for k in _list_keys(s3, bucket, "pdfs/") if k.endswith(".pdf")}
    path = Path("data/manifest.csv")
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fields, rows = reader.fieldnames, list(reader)
    rows, notes = reconcile_manifest(rows, archived)
    print(f"R2 archive: {len(archived):,} PDFs. Manifest corrections: {len(notes)}")
    for n in notes:
        print(f"  {n}")
    log = _keys(Path("data/parse_log.csv"), "parse_log.csv") if Path("data/parse_log.csv").exists() else {}
    wanted = [r["filename"] for r in rows if r["status"] == "downloaded"
              and r["gazette_type"] != "weekly_outcome" and (everything or r["filename"] not in log)]
    print(f"PDFs to restore for parsing: {len(wanted):,}")
    if dry_run:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    ledger, bad = pdf_ledger.load(), []
    Path("data/pdfs").mkdir(parents=True, exist_ok=True)
    for name in wanted:
        dest = Path("data/pdfs") / name
        if not dest.exists():
            s3.download_file(Bucket=bucket, Key=f"pdfs/{name}", Filename=str(dest))
        if name in ledger and pdf_ledger.sha256_file(dest) != ledger[name][0]:
            bad.append(name)
    if bad:
        _stop(f"{len(bad)} restored PDF(s) do not match the hash ledger, e.g. {bad[0]}")
    print("Reconcile complete.")


def push_pdfs(dry_run: bool = False) -> None:
    _require_production(dry_run)
    s3, bucket = _private()
    if not dry_run:
        _require_lock(s3, bucket)

    pdf_dir = Path("data/pdfs")
    if not pdf_dir.exists():
        print("data/pdfs/ not found — nothing to archive.")
        return

    pdfs = sorted(pdf_dir.glob("*.pdf"))
    print(f"Archiving {len(pdfs)} PDFs → private R2 pdfs/")
    if dry_run:
        print("Mode: dry run\n")

    total_mb = 0.0
    entries = {}
    for pdf in pdfs:
        r2_key = f"pdfs/{pdf.name}"
        # Hashed once here and reused for the R2 stamp and the ledger, so the value
        # recorded in the release is the hash of the bytes actually archived.
        local_hash = pdf_ledger.sha256_file(pdf)
        entries[pdf.name] = (local_hash, pdf.stat().st_size)
        msg = _push_one(s3, bucket, str(pdf), r2_key, dry_run, local_hash=local_hash)
        print(f"  {msg}")
        if msg.startswith("pushed"):
            total_mb += pdf.stat().st_size / 1e6

    _update_ledger(entries, dry_run)

    print()
    if dry_run:
        print("Dry run complete.")
    else:
        print(f"Archive complete. {total_mb:.1f} MB uploaded this run.")


def _update_ledger(entries: dict, dry_run: bool) -> dict:
    """Merge hashes into data/pdf_hashes.csv and report. Shared by push-pdfs and
    hash-pdfs so both paths warn identically on a reissue."""
    summary = pdf_ledger.update(entries, dry_run=dry_run)
    print()
    print("  -- pdf hash ledger --")
    verb = "would hold" if dry_run else "holds"
    print(f"  {len(summary['added']):,} added, {len(summary['changed']):,} changed, "
          f"{summary['unchanged']:,} unchanged; ledger {verb} {summary['total']:,} PDFs")
    # A changed hash means APSC reissued a PDF we have already parsed. Loud, with
    # the blast radius, because the rows parsed from the old bytes are now stale
    # relative to the hash the release records for them.
    for line in summary["changed"]:
        print(f"  ::warning::source PDF reissued: {line}")
    if summary["changed"]:
        print(f"  {len(summary['changed'])} PDF(s) reissued — reparse them to bring "
              f"parsed rows back in line with the recorded hash.")
    return summary


def hash_pdfs(all_files: bool = False, dry_run: bool = False) -> None:
    """Hash data/pdfs/ into the ledger. No R2 access, no credentials required."""
    pdf_dir = Path("data/pdfs")
    if not pdf_dir.exists():
        print("data/pdfs/ not found — nothing to hash.")
        return
    scope = "all local PDFs" if all_files else "PDFs not yet in the ledger"
    print(f"Hashing {scope} → {pdf_ledger.LEDGER_PATH}")
    if dry_run:
        print("Mode: dry run\n")
    entries = pdf_ledger.hash_dir(pdf_dir, only_missing=not all_files)
    print(f"  hashed {len(entries):,} file(s)")
    _update_ledger(entries, dry_run)


# ── Publish guard ──────────────────────────────────────────────────────────────
#
# On 2026-08-25 a local pipeline run published a release built from a corpus five
# weeks stale, dropping 694 rows that had already been published. Nothing caught
# it: the build-side floor (min_release_rows) was a hand-maintained 87,000 that
# the truncated 87,801-row build cleared comfortably.
#
# The guard below runs live against R2 immediately before any push. Its authority
# is deliberately NOT parse_log.csv or any other object push writes — after a bad
# push those agree with local and the check passes silently, which is precisely
# how the incident stayed invisible. Both watermarks below are things this action
# cannot lower:
#
#   Snapshot watermark  highest row_count among recent dated release snapshots.
#                       push overwrites only the CURRENT day's snapshot, so every
#                       earlier date is immutable. Read the MAX, never the latest
#                       — on 2026-08-25 the latest read 87,801 for fourteen hours
#                       while the max correctly stood at 88,495.
#   Corpus watermark    max gazette date across the pdfs/ archive. push never
#                       writes pdfs/, and push-pdfs only ever adds, so it rises
#                       monotonically. An issue can have no notice (daily issues
#                       around Christmas). So for each PDF dated after the last notice
#                       of the release, the guard reads the PDF itself and looks for a
#                       vacancy number. It does not take the parser's word for it.
#
# They fail differently and are both worth having: a build that gains rows in one
# period while silently losing another can clear the snapshot watermark, and the
# corpus watermark catches exactly that.

SNAPSHOT_WINDOW = 12   # dated snapshots consulted; see _snapshot_watermark

_MONTHS = {m: i for i, m in enumerate(
    ["January", "February", "March", "April", "May", "June", "July",
     "August", "September", "October", "November", "December"], 1)}
_PDF_DATE_RE = re.compile(r"(\d{2}) (\w+) (\d{4})\.pdf$")


def _list_keys(s3, bucket: str, prefix: str) -> list:
    keys, token = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in resp.get("Contents", [])]
        if not resp.get("IsTruncated"):
            break
        token = resp["NextContinuationToken"]
    return keys


def _snapshot_watermark(s3, bucket: str, window: int = SNAPSHOT_WINDOW) -> tuple:
    """Return (max_row_count, [(date, rows), ...]) over the last `window` snapshots.

    Returns (None, []) when no snapshot sidecars exist yet (first ever publish).
    """
    # Not the corrected copies (-r1): they repeat the row_count of the copy they replace, and
    # would take its place in the window.
    keys = sorted(k for k in _list_keys(s3, bucket, "snapshots/aps_gazette_vacancies-")
                  if re.search(r"-\d{8}\.meta\.json$", k))
    entries = []
    for key in keys[-window:]:
        try:
            meta = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            date = key.rsplit("-", 1)[-1].replace(".meta.json", "")
            entries.append((date, int(meta["row_count"])))
        except Exception:
            continue          # an unreadable sidecar must not silently lower the mark
    if not entries:
        return None, []
    return max(r for _, r in entries), entries


def _archive_dates(s3, bucket: str) -> list:
    """Return [(YYYY-MM-DD, key), ...] for the pdfs/ archive, oldest first."""
    found = []
    for key in _list_keys(s3, bucket, "pdfs/"):
        m = _PDF_DATE_RE.search(key)
        if m:
            found.append((f"{m.group(3)}-{_MONTHS[m.group(2)]:02d}-{m.group(1)}", key))
    return sorted(found)


def _corpus_watermark(s3, bucket: str) -> str | None:
    """Return the max gazette date (YYYY-MM-DD) across the pdfs/ archive."""
    dates = _archive_dates(s3, bucket)
    return dates[-1][0] if dates else None


def _pdf_text(body: bytes) -> str:
    with tempfile.NamedTemporaryFile(suffix=".pdf") as f:
        f.write(body)
        f.flush()
        return subprocess.run(["pdftotext", f.name, "-"], capture_output=True, text=True,
                              check=True, timeout=120).stdout


def _notices_in_pdf(s3, bucket: str, key: str) -> int | None:
    """Count the vacancy numbers in an archived PDF. None if its text cannot be read."""
    try:
        text = _pdf_text(_read(s3, bucket, key)[0])
    except (OSError, TypeError, ValueError, subprocess.SubprocessError):
        return None
    if "Public Service Gazette" not in text:      # every issue has it, also one without a notice
        return None
    # A promotion notice names the earlier advertisement: "Advertised", then its number.
    text = re.sub(r"\bAdvertised\s+VN-\s*\d+", "", text)
    return len(set(re.findall(r"VN-\s*\d+", text)))


def check_publish_guard(s3_pub, bkt_pub, s3_priv, bkt_priv) -> list:
    """Compare the release about to be pushed against both R2 watermarks.

    Returns a list of failure strings; empty means safe to publish. Always prints
    the snapshot window it consulted, so the guard's reach is legible at the
    moment it matters rather than assumed from the default.
    """
    print("  -- publish guard --")
    meta_path = Path("data/release/aps_gazette_vacancies.meta.json")
    if not meta_path.exists():
        return [f"no local sidecar at {meta_path} — nothing to verify"]
    local = json.loads(meta_path.read_text())
    cand_rows = int(local["row_count"])
    cand_date = local.get("corpus_max_gazette_date")

    failures = []

    mark, entries = _snapshot_watermark(s3_pub, bkt_pub)
    if mark is None:
        print("     snapshots: none found — first publish, row-count check skipped")
    else:
        span = f"{entries[0][0]}..{entries[-1][0]}"
        print(f"     snapshots read: {len(entries)} of last {SNAPSHOT_WINDOW}  ({span})")
        print(f"       {', '.join(f'{d}={r:,}' for d, r in entries)}")
        print(f"     highest published row_count: {mark:,}   candidate: {cand_rows:,}")
        if cand_rows < mark:
            failures.append(
                f"row_count {cand_rows:,} is below the highest published "
                f"({mark:,}, in the {span} window) — publishing would drop "
                f"{mark - cand_rows:,} rows"
            )

    archive = _archive_dates(s3_priv, bkt_priv)
    corpus = archive[-1][0] if archive else None
    if corpus is None:
        print("     pdfs/: empty — corpus check skipped")
    elif cand_date is None:
        print("     corpus: sidecar has no corpus_max_gazette_date — check skipped "
              "(rebuild to populate it)")
    else:
        print(f"     archived gazettes to: {corpus}   candidate corpus to: {cand_date}")
        for issued, key in archive:
            if issued <= cand_date:
                continue
            n = _notices_in_pdf(s3_priv, bkt_priv, key)
            print(f"       issue of {issued}, after the last notice: "
                  f"{'not readable' if n is None else f'{n} vacancy numbers'}")
            if n is None:
                failures.append(f"corpus ends {cand_date} and the archived issue of {issued} cannot be read")
            elif n:
                failures.append(
                    f"corpus ends {cand_date} but the archived issue of {issued} has "
                    f"{n} vacancy numbers — the build is missing parsed issues"
                )

    print("     VERDICT: " + ("clear" if not failures else "BLOCKED"))
    for f in failures:
        print(f"       - {f}")
    return failures


# ── Release ───────────────────────────────────────────────────────────────────

def previous(dry_run: bool = False) -> None:
    """Fetch the current public release to data/previous/."""
    s3, bucket = _public()
    for name in ("aps_gazette_vacancies.parquet", "aps_gazette_vacancies.meta.json"):
        print(f"  {_pull_one(s3, bucket, f'gazette/{name}', str(PREVIOUS_DIR / name), dry_run)}")


def release_is_checked() -> list:
    """Failures that mean the files in data/release/ are not a complete, checked release."""
    paths = [RELEASE_DIR / n for n in RELEASE_FILES]
    absent = [str(p) for p in paths + [CHECK_REPORT] if not p.exists()]
    if absent:
        return [f"missing: {', '.join(absent)}"]
    meta, report = json.loads(paths[2].read_text()), json.loads(CHECK_REPORT.read_text())
    failures = []
    if meta.get("pipeline_stage") != "08_classify_job_family":
        failures.append(f"pipeline_stage is {meta.get('pipeline_stage')}, not the last build step")
    for entry in meta["files"]:
        if _sha256_file(RELEASE_DIR / entry["key"]) != entry["sha256"]:
            failures.append(f"{entry['key']} does not match its .meta.json")
    if report.get("parquet_sha256") != meta["files"][0]["sha256"]:
        failures.append("the check report is for another build")
    elif report.get("verdict") != "pass":
        failures.append("10_check_release.py did not pass this build")
    return failures


def store_candidate(dry_run: bool = False) -> None:
    """Save the build and its report, passed or not, under candidates/<run>/ (private)."""
    _require_production(dry_run)
    s3, bucket = _private()
    if not dry_run:
        _require_lock(s3, bucket)
    for path in [RELEASE_DIR / n for n in RELEASE_FILES] + [CHECK_REPORT]:
        print(f"  [private] {_push_one(s3, bucket, str(path), f'candidates/{_run_id()}/{path.name}', dry_run)}")
    print(f"\nCandidate id: {_run_id()}")


def fetch_candidate(candidate: str, dry_run: bool = False) -> None:
    if not re.fullmatch(r"\d+-\d+", candidate or ""):
        _stop("Give a candidate id such as 41016707788-1.")
    s3, bucket = _private()
    for path in [RELEASE_DIR / n for n in RELEASE_FILES] + [CHECK_REPORT]:
        key = f"candidates/{candidate}/{path.name}"
        if _etag(s3, bucket, key) is None:
            _stop(f"Not in R2: {key}")
        print(f"  {_pull_one(s3, bucket, key, str(path), dry_run)}")


def publish(dry_run: bool = False, force_stale: bool = False) -> None:
    _require_production(dry_run)
    s3_priv, bkt_priv = _private()
    s3_pub, bkt_pub = _public()
    if not dry_run:
        _require_lock(s3_priv, bkt_priv)
    incomplete = release_is_checked()
    if incomplete:
        for f in incomplete:
            print(f"  - {f}")
        _stop("Not published. The public release is unchanged.")
    failures = check_publish_guard(s3_pub, bkt_pub, s3_priv, bkt_priv)
    if failures and not force_stale and not dry_run:
        _stop("Not published: the release is older or smaller than what R2 holds. "
              "The public release is unchanged.")
    # Snapshots first: they are what check_publish_guard reads. If the run stops between
    # the two, the next run sees the higher count and cannot publish fewer rows.
    day = datetime.now(timezone.utc).strftime("%Y%m%d")
    for name in ("aps_gazette_vacancies.parquet", "aps_gazette_vacancies.meta.json"):
        stem, ext = name.split(".", 1)
        print(f"  [public ] {_push_one(s3_pub, bkt_pub, str(RELEASE_DIR / name), f'snapshots/{stem}-{day}.{ext}', dry_run)}")
    for local, key in PUSH_PUBLIC:
        print(f"  [public ] {_push_one(s3_pub, bkt_pub, local, key, dry_run)}")
    print("\nPublished." if not dry_run else "\nDry run complete.")


def status() -> None:
    """Read-only summary of the lock, the state, the candidates and the public release."""
    s3, bucket = _private()
    body, _ = _read(s3, bucket, LOCK_KEY)
    print("lock:      ", body.decode() if body else "never taken")
    for name, _local in STATE:
        try:
            h = s3.head_object(Bucket=bucket, Key=name)
            print(f"state:      {h['LastModified']:%Y-%m-%d %H:%M} {h['ContentLength']:>12,} {name}")
        except Exception as e:
            if _error_code(e) not in ("404", "NoSuchKey"):
                raise
            print(f"state:      absent {name}")
    print("archive:    latest issue", _corpus_watermark(s3, bucket))
    for c in sorted({k.split("/")[1] for k in _list_keys(s3, bucket, "candidates/")}):
        report, _ = _read(s3, bucket, f"candidates/{c}/{CHECK_REPORT.name}")
        print(f"candidate:  {c} {json.loads(report)['verdict'] if report else 'no report'}")
    s3, bucket = _public()
    meta, _ = _read(s3, bucket, "gazette/aps_gazette_vacancies.meta.json")
    m = json.loads(meta)
    print(f"public:     {m['dataset_version']} built {m['build_timestamp_utc'][:16]} "
          f"{int(m['row_count']):,} rows to {m['corpus_max_gazette_date']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Read and write the production state in Cloudflare R2. See the docstring.")
    parser.add_argument("command", choices=[
        "lock", "pull", "reconcile", "push-pdfs", "push-state", "previous", "store-candidate",
        "fetch-candidate", "publish", "unlock", "status", "hash-pdfs"])
    parser.add_argument("--dry-run", action="store_true", help="change nothing in R2")
    parser.add_argument("--all", action="store_true",
                        help="reconcile: restore every PDF. hash-pdfs: hash every PDF again")
    parser.add_argument("--group", choices=list(GROUPS), default="all",
                        help="push-state: which part of the state to save")
    parser.add_argument("--candidate", help="fetch-candidate: the id printed by store-candidate")
    parser.add_argument("--force-stale", action="store_true",
                        help="publish a release that is older or smaller. Only for a "
                             "deliberate, understood regression")
    args = parser.parse_args()
    {
        "lock":            lock,
        "unlock":          unlock,
        "status":          status,
        "pull":            lambda: pull(args.dry_run),
        "reconcile":       lambda: reconcile(args.all, args.dry_run),
        "push-pdfs":       lambda: push_pdfs(args.dry_run),
        "push-state":      lambda: push_state(args.group, args.dry_run),
        "previous":        lambda: previous(args.dry_run),
        "store-candidate": lambda: store_candidate(args.dry_run),
        "fetch-candidate": lambda: fetch_candidate(args.candidate, args.dry_run),
        "publish":         lambda: publish(args.dry_run, args.force_stale),
        "hash-pdfs":       lambda: hash_pdfs(args.all, args.dry_run),
    }[args.command]()
