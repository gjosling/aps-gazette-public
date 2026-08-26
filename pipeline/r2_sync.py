#!/usr/bin/env python3
"""
r2_sync.py — Sync pipeline state and release files with Cloudflare R2.

Used by CI to persist state across runs. Local pipeline scripts (01–06) are
unaffected — they only read and write data/ on disk. This script is the CI
wrapper that bookends each run:

  pull       (start of run)  R2 → local  Restore manifest, parse log, and
                                          accumulated raw parquet so the pipeline
                                          only processes files it hasn't seen before.

  push-pdfs  (after download) local → R2  Archive new PDFs to the private bucket
                                          under pdfs/. Idempotent — already-archived
                                          PDFs are skipped by sha256 comparison. Also
                                          records each PDF's hash in the ledger
                                          (data/pdf_hashes.csv), which backs the
                                          gazette_pdf_sha256 release column.

  hash-pdfs  (manual only)   local only   Hash data/pdfs/ into the ledger without
                                          touching R2. --all re-hashes everything;
                                          the default covers only PDFs the ledger
                                          does not yet know. Used for the backfill
                                          and after a local-only download.

  push       (end of run)    local → R2  Persist updated state files and publish
                                          the release parquet, CSV, sidecar JSON and
                                          changelog. Also writes a dated snapshot of
                                          the published release (see below).

  pull-pdfs  (manual only)   R2 → local  Restore the full PDF archive from R2 to
                                          data/pdfs/. Used before a full reparse;
                                          never called in normal CI.

Pull is graceful: missing objects (first run, or partial state) are skipped
without error. Push is idempotent: each object's local SHA-256 is compared with
the `sha256` user-metadata stamped on the remote object (S3 ETags are not content
hashes for multipart uploads, so they are not used); a file whose hash already
matches the remote is skipped, otherwise it is uploaded with the hash stamped as
metadata. Objects uploaded before this scheme existed have no sha256 metadata and
re-upload once to become stamped.

Dated snapshots (R2-versioning substitute): Cloudflare R2 has no object
versioning, so after each push the release parquet, its sidecar JSON, and the
private classifications parquet are additionally copied to
snapshots/<name>-YYYYMMDD.<ext> (current UTC date). Re-running push the same day
overwrites that day's snapshot — the last build of a day wins. Snapshots are kept
indefinitely; this script deletes nothing, ever.

Two buckets, separate credentials, shared Cloudflare account:
  Private  pipeline state (manifest, parse log, raw parquet) and PDF archive
  Public   release files (parquet, CSV)

Required environment variables:
    R2_ACCOUNT_ID                Cloudflare account ID (shared; builds endpoint URL)
    R2_PRIVATE_ACCESS_KEY_ID     Access key for the private bucket
    R2_PRIVATE_SECRET_ACCESS_KEY Secret key for the private bucket
    R2_PRIVATE_BUCKET            Private bucket name
    R2_PUBLIC_ACCESS_KEY_ID      Access key for the public bucket
    R2_PUBLIC_SECRET_ACCESS_KEY  Secret key for the public bucket
    R2_PUBLIC_BUCKET             Public bucket name

Usage:
    python pipeline/r2_sync.py pull [--dry-run]
    python pipeline/r2_sync.py push-pdfs [--dry-run]
    python pipeline/r2_sync.py push [--dry-run] [--force-stale]
    python pipeline/r2_sync.py pull-pdfs [--dry-run]
    python pipeline/r2_sync.py hash-pdfs [--all] [--dry-run]
"""

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pdf_ledger

load_dotenv()

# Pull: (r2_key, local_path) — missing R2 objects are skipped silently.
PULL_PRIVATE = [
    ("manifest.csv",                          "data/manifest.csv"),
    ("pdf_hashes.csv",                        "data/pdf_hashes.csv"),
    ("parse_log.csv",                         "data/parse_log.csv"),
    ("gazette_vacancies_raw.parquet",         "data/gazette_vacancies_raw.parquet"),
    ("job_family_classifications.parquet",    "data/job_family_classifications.parquet"),
]

# Push private: (local_path, r2_key) — missing local files are skipped with a warning.
PUSH_PRIVATE = [
    ("data/manifest.csv",                          "manifest.csv"),
    ("data/pdf_hashes.csv",                        "pdf_hashes.csv"),
    ("data/parse_log.csv",                         "parse_log.csv"),
    ("data/gazette_vacancies_raw.parquet",         "gazette_vacancies_raw.parquet"),
    ("data/job_family_classifications.parquet",    "job_family_classifications.parquet"),
]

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


def pull(dry_run: bool = False) -> None:
    _check_env("R2_ACCOUNT_ID",
               "R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY", "R2_PRIVATE_BUCKET")
    s3     = _s3_client("R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY")
    bucket = os.environ["R2_PRIVATE_BUCKET"]
    if dry_run:
        print("Mode: dry run\n")
    for r2_key, local in PULL_PRIVATE:
        print(f"  {_pull_one(s3, bucket, r2_key, local, dry_run)}")
    print()
    print("Pull complete.")


def push_pdfs(dry_run: bool = False) -> None:
    _check_env("R2_ACCOUNT_ID",
               "R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY", "R2_PRIVATE_BUCKET")
    s3     = _s3_client("R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY")
    bucket = os.environ["R2_PRIVATE_BUCKET"]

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


def pull_pdfs(dry_run: bool = False) -> None:
    """Download all archived PDFs from R2 to data/pdfs/. Used before a full reparse."""
    _check_env("R2_ACCOUNT_ID",
               "R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY", "R2_PRIVATE_BUCKET")
    s3     = _s3_client("R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY")
    bucket = os.environ["R2_PRIVATE_BUCKET"]

    paginator = s3.get_paginator("list_objects_v2")
    keys = [
        obj["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix="pdfs/")
        for obj in page.get("Contents", [])
    ]
    print(f"Found {len(keys)} archived PDFs in R2 pdfs/")
    if dry_run:
        print("Mode: dry run\n")

    for key in keys:
        local = f"data/{key}"   # data/pdfs/<filename>.pdf
        print(f"  {_pull_one(s3, bucket, key, local, dry_run)}")

    print()
    print("Pull PDFs complete.")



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
#                       monotonically.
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
    keys = sorted(k for k in _list_keys(s3, bucket, "snapshots/aps_gazette_vacancies-")
                  if k.endswith(".meta.json"))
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


def _corpus_watermark(s3, bucket: str) -> str | None:
    """Return the max gazette date (YYYY-MM-DD) across the pdfs/ archive."""
    best = None
    for key in _list_keys(s3, bucket, "pdfs/"):
        m = _PDF_DATE_RE.search(key)
        if not m:
            continue
        date = f"{m.group(3)}-{_MONTHS[m.group(2)]:02d}-{m.group(1)}"
        if best is None or date > best:
            best = date
    return best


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

    corpus = _corpus_watermark(s3_priv, bkt_priv)
    if corpus is None:
        print("     pdfs/: empty — corpus check skipped")
    elif cand_date is None:
        print("     corpus: sidecar has no corpus_max_gazette_date — check skipped "
              "(rebuild to populate it)")
    else:
        print(f"     archived gazettes to: {corpus}   candidate corpus to: {cand_date}")
        if cand_date < corpus:
            failures.append(
                f"corpus ends {cand_date} but the PDF archive holds gazettes to "
                f"{corpus} — the build is missing parsed issues"
            )

    print("     VERDICT: " + ("clear" if not failures else "BLOCKED"))
    for f in failures:
        print(f"       - {f}")
    return failures


# ── Ledger guard ───────────────────────────────────────────────────────────────
#
# data/pdf_hashes.csv is private state, and the publish guard above does not cover
# private state — its two watermarks are the published snapshots and the pdfs/
# archive. That leaves the ledger exposed to exactly the 1.8.0 failure: a stale
# working copy pushed over newer remote state, silently. Merge-not-rewrite makes an
# in-process run unable to shrink the ledger, but it cannot help a working copy that
# was already stale when the run started (or one that never pulled).
#
# So: before push writes anything, read the REMOTE ledger and refuse if the local
# one has fewer rows, or has lost a filename the remote holds. The ledger only ever
# grows, so either is a regression. Override with --force-stale, the same shape as
# the publish guard.


def _read_remote_ledger(s3, bucket: str):
    """Return (row_count, {filenames}) for the remote ledger.

    (None, None)     no remote ledger yet — first push, nothing to regress against.
    ("unreadable", …) present but unparsable — the caller treats this as a failure:
                     an object we cannot read is one we cannot prove we are not
                     truncating, and silence is what made 2026-08-25 invisible.
    """
    import csv as _csv
    import io as _io
    try:
        body = s3.get_object(Bucket=bucket, Key="pdf_hashes.csv")["Body"].read()
    except Exception as e:
        code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey"):
            return None, None
        return "unreadable", str(e)
    try:
        rows = list(_csv.DictReader(_io.StringIO(body.decode())))
        return len(rows), {r["filename"] for r in rows}
    except Exception as e:                                   # pragma: no cover
        return "unreadable", str(e)


def check_ledger_guard(s3_priv, bkt_priv) -> list:
    """Refuse to push a hash ledger that is smaller than the one already in R2."""
    print("  -- ledger guard --")
    local_path = Path("data/pdf_hashes.csv")
    if not local_path.exists():
        print("     no local ledger — push will skip it, remote untouched")
        return []

    local = pdf_ledger.load(local_path)
    remote_n, remote_names = _read_remote_ledger(s3_priv, bkt_priv)

    if remote_n is None:
        print(f"     remote: none yet — first push of {len(local):,} PDFs")
        return []
    if remote_n == "unreadable":
        print(f"     remote ledger unreadable: {remote_names}")
        return ["remote pdf_hashes.csv exists but could not be read — refusing to "
                "overwrite state that cannot be compared"]

    print(f"     remote ledger: {remote_n:,} PDFs   local: {len(local):,}")
    failures = []
    if len(local) < remote_n:
        failures.append(
            f"pdf_hashes.csv has {len(local):,} rows locally but {remote_n:,} in R2 — "
            f"pushing would drop {remote_n - len(local):,} PDF hashes (stale working "
            f"copy? run `r2_sync.py pull` first)"
        )
    lost = remote_names - set(local)
    if lost:
        ex = ", ".join(sorted(lost)[:3])
        failures.append(
            f"pdf_hashes.csv is missing {len(lost):,} filename(s) present in R2 "
            f"(e.g. {ex}) — the ledger only ever grows"
        )
    print("     VERDICT: " + ("clear" if not failures else "BLOCKED"))
    for f in failures:
        print(f"       - {f}")
    return failures


def push(dry_run: bool = False, force_stale: bool = False) -> None:
    _check_env("R2_ACCOUNT_ID",
               "R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY", "R2_PRIVATE_BUCKET",
               "R2_PUBLIC_ACCESS_KEY_ID",  "R2_PUBLIC_SECRET_ACCESS_KEY",  "R2_PUBLIC_BUCKET")
    s3_priv = _s3_client("R2_PRIVATE_ACCESS_KEY_ID", "R2_PRIVATE_SECRET_ACCESS_KEY")
    s3_pub  = _s3_client("R2_PUBLIC_ACCESS_KEY_ID",  "R2_PUBLIC_SECRET_ACCESS_KEY")
    bkt_priv = os.environ["R2_PRIVATE_BUCKET"]
    bkt_pub  = os.environ["R2_PUBLIC_BUCKET"]
    if dry_run:
        print("Mode: dry run\n")

    # Guards first: nothing is written until the release clears both watermarks and
    # the private hash ledger is shown not to be regressing.
    failures = check_publish_guard(s3_pub, bkt_pub, s3_priv, bkt_priv)
    print()
    failures += check_ledger_guard(s3_priv, bkt_priv)
    if failures:
        if force_stale:
            print("\n  --force-stale given: publishing anyway.\n")
        elif dry_run:
            print("\n  Dry run: a real push would be BLOCKED here.\n")
        else:
            print("\nPush aborted. Rebuild from a current corpus, or pass "
                  "--force-stale if this regression is intended.", file=sys.stderr)
            sys.exit(1)
    print()

    total_mb = 0.0
    print("  -- private --")
    for local, r2_key in PUSH_PRIVATE:
        msg = _push_one(s3_priv, bkt_priv, local, r2_key, dry_run)
        print(f"  [private] {msg}")
        if msg.startswith("pushed"):
            total_mb += Path(local).stat().st_size / 1e6

    # ── Dated snapshots (R2-versioning substitute; kept indefinitely) ───────────
    # Copy to snapshots/<name>-YYYYMMDD.<ext>. Unconditional for the date:
    # same-day re-runs overwrite that day's snapshot.
    #
    # DESTINATION IS PER-ROW, never a default. The release parquet and its sidecar
    # are public artefacts and their snapshots are public; the raw parquet,
    # manifest, parse log and classifications are private pipeline state and their
    # snapshots MUST stay in the private bucket. Each row names its own client and
    # bucket so a new entry cannot inherit the wrong one by position.
    #
    # The raw parquet, manifest and parse log were previously un-snapshotted. That
    # is why the 2026-08-25 incident was a rebuild from PDFs rather than a restore:
    # the single mutable copy of each had already been overwritten. Retention is
    # deliberately unbounded — a rolling window's failure mode is a cliff, and the
    # cliff is exactly that incident.
    #
    # ORDER MATTERS: snapshots are written BEFORE the public release, because
    # they are the authority check_publish_guard reads. If a push dies between
    # the two, the watermark is higher than what is live — conservative, so the
    # next guard over-blocks rather than going blind. The reverse order would
    # publish rows no immutable record covers.
    date = datetime.now(timezone.utc).strftime("%Y%m%d")
    snapshots = [
        (s3_pub,  bkt_pub,  "data/release/aps_gazette_vacancies.parquet",   f"snapshots/aps_gazette_vacancies-{date}.parquet"),
        (s3_pub,  bkt_pub,  "data/release/aps_gazette_vacancies.meta.json", f"snapshots/aps_gazette_vacancies-{date}.meta.json"),
        (s3_priv, bkt_priv, "data/job_family_classifications.parquet",      f"snapshots/job_family_classifications-{date}.parquet"),
        (s3_priv, bkt_priv, "data/gazette_vacancies_raw.parquet",           f"snapshots/gazette_vacancies_raw-{date}.parquet"),
        (s3_priv, bkt_priv, "data/manifest.csv",                            f"snapshots/manifest-{date}.csv"),
        (s3_priv, bkt_priv, "data/pdf_hashes.csv",                          f"snapshots/pdf_hashes-{date}.csv"),
        (s3_priv, bkt_priv, "data/parse_log.csv",                           f"snapshots/parse_log-{date}.csv"),
    ]
    print("  -- snapshots --")
    for s3, bkt, local, r2_key in snapshots:
        dest = "public " if bkt == bkt_pub else "private"
        msg = _push_one(s3, bkt, local, r2_key, dry_run)
        print(f"  [{dest}] {msg}")
        if msg.startswith("pushed"):
            total_mb += Path(local).stat().st_size / 1e6

    print("  -- public --")
    for local, r2_key in PUSH_PUBLIC:
        msg = _push_one(s3_pub, bkt_pub, local, r2_key, dry_run)
        print(f"  [public ] {msg}")
        if msg.startswith("pushed"):
            total_mb += Path(local).stat().st_size / 1e6


    print()
    if dry_run:
        print("Dry run complete.")
    else:
        print(f"Push complete. {total_mb:.1f} MB uploaded this run.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Sync pipeline state and release files with Cloudflare R2."
    )
    parser.add_argument(
        "direction",
        choices=["pull", "push-pdfs", "push", "pull-pdfs", "hash-pdfs"],
        help=(
            "pull: R2 → local (run before pipeline).  "
            "push-pdfs: archive PDFs to private R2 (run after download).  "
            "push: local → R2 (run after pipeline).  "
            "pull-pdfs: restore full PDF archive (manual, before full reparse).  "
            "hash-pdfs: hash data/pdfs/ into the hash ledger, no R2 access."
        ),
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="print what would be transferred without actually transferring",
    )
    parser.add_argument(
        "--all", action="store_true",
        help="hash-pdfs only: re-hash every local PDF rather than just those the "
             "ledger does not yet cover (this is what detects a reissued PDF)",
    )
    parser.add_argument(
        "--force-stale", action="store_true",
        help="publish even if the release fails the staleness guard (push only). "
             "Only for a deliberate, understood regression — read the guard output first",
    )
    args = parser.parse_args()

    if args.direction == "pull":
        pull(dry_run=args.dry_run)
    elif args.direction == "push-pdfs":
        push_pdfs(dry_run=args.dry_run)
    elif args.direction == "push":
        push(dry_run=args.dry_run, force_stale=args.force_stale)
    elif args.direction == "hash-pdfs":
        hash_pdfs(all_files=args.all, dry_run=args.dry_run)
    else:
        pull_pdfs(dry_run=args.dry_run)
