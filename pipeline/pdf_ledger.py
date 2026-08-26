#!/usr/bin/env python3
"""
pdf_ledger.py — maintained SHA-256 ledger for the archived source gazette PDFs.

Backs the `gazette_pdf_sha256` release column. One row per archived PDF:

    filename,sha256,bytes

Why a persisted ledger rather than hashing at build time
-------------------------------------------------------
CI discards PDFs when the runner exits (see README), so a build-time hash of
data/pdfs/ would cover only the handful of PDFs that run downloaded — a few of
the ~560 PDFs behind the release, and null for the rest. The ledger is therefore
pipeline state in the same class as manifest.csv and parse_log.csv: pulled from
private R2 at the start of a run, updated when PDFs are archived, pushed and
snapshotted at the end.

MERGE, NEVER REWRITE. A CI run sees only its own new downloads. update() unions
new entries onto whatever the ledger already holds; it never drops a filename.
A rewrite would truncate the ledger to one morning's downloads.

Relationship to data/pdf_sha256.csv
-----------------------------------
Two different artefacts, deliberately kept apart:

  data/pdf_sha256.csv   FROZEN integrity baseline. Never written by the pipeline.
  data/pdf_hashes.csv   LIVE state (this module). Populates the release column.

Confusing them breaks something in one direction or the other. The full comparison,
and why the baseline stays frozen, is in docs/notes/pdf-hash-files.md.

Usage (via r2_sync.py):
    python pipeline/r2_sync.py hash-pdfs          # hash PDFs not yet in the ledger
    python pipeline/r2_sync.py hash-pdfs --all    # re-hash every local PDF
"""

import hashlib
from pathlib import Path

import pandas as pd

LEDGER_PATH = Path("data/pdf_hashes.csv")
PDF_DIR     = Path("data/pdfs")
COLUMNS     = ["filename", "sha256", "bytes"]

MANIFEST_PATH = Path("data/manifest.csv")
RAW_PATH      = Path("data/gazette_vacancies_raw.parquet")
RELEASE_PATH  = Path("data/release/aps_gazette_vacancies.parquet")

# gazette_type is renamed for the release; map back to reach the manifest vocabulary.
_RELEASE_TO_MANIFEST_TYPE = {"combined": "weekly_old", "vacancy_only": "weekly_vacancy"}


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    """Stream the file in 1 MiB chunks and return its hex SHA-256."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def load(path: Path = LEDGER_PATH) -> dict:
    """Return {filename: (sha256, bytes)}. Empty dict when the ledger is absent."""
    path = Path(path)
    if not path.exists():
        return {}
    df = pd.read_csv(path)
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{path} missing column(s): {missing}")
    return {r.filename: (r.sha256, int(r.bytes)) for r in df.itertuples()}


# ── Blast radius of a changed hash ────────────────────────────────────────────
#
# A filename whose hash CHANGES means APSC reissued that PDF. The rows already
# parsed from the old bytes are now stale relative to the hash the release will
# record for them, so the warning has to carry the size of the problem, not just
# the filename. Reported from the raw parquet (present in CI at push-pdfs time,
# pre-dedup, so it is the true parse blast radius) and additionally from the
# release parquet when one exists locally.

def _gazette_triple(filename: str):
    """Return (gazette_id, gazette_date, gazette_type) for a filename, or None."""
    if not MANIFEST_PATH.exists():
        return None
    m = pd.read_csv(MANIFEST_PATH)
    hit = m[m["filename"] == filename]
    if not len(hit):
        return None
    r = hit.iloc[0]
    return r["gazette_id"], str(r["gazette_date"])[:10], r["gazette_type"]


def blast_radius(filename: str) -> str:
    """Human-readable description of what a reissue of `filename` affects."""
    triple = _gazette_triple(filename)
    if triple is None:
        return f"{filename} (not in manifest — no parsed rows attributed to it)"
    gid, gdate, gtype = triple
    parts = [f"{filename}", f"gazette {gid} {gdate} ({gtype})"]

    if RAW_PATH.exists():
        raw = pd.read_parquet(RAW_PATH, columns=["gazette_id", "gazette_date", "gazette_type"])
        n = int(((raw["gazette_id"] == gid)
                 & (pd.to_datetime(raw["gazette_date"]).dt.strftime("%Y-%m-%d") == gdate)
                 & (raw["gazette_type"] == gtype)).sum())
        parts.append(f"{n:,} parsed row(s) from the old bytes")

    if RELEASE_PATH.exists():
        rel = pd.read_parquet(RELEASE_PATH, columns=["gazette_id", "gazette_date", "gazette_type"])
        rel_type = rel["gazette_type"].map(lambda t: _RELEASE_TO_MANIFEST_TYPE.get(t, t))
        n = int(((rel["gazette_id"] == gid)
                 & (pd.to_datetime(rel["gazette_date"]).dt.strftime("%Y-%m-%d") == gdate)
                 & (rel_type == gtype)).sum())
        parts.append(f"{n:,} release row(s)")

    return " — ".join(parts)


# ── Update ────────────────────────────────────────────────────────────────────

def update(entries: dict, path: Path = LEDGER_PATH, dry_run: bool = False) -> dict:
    """Merge {filename: (sha256, bytes)} into the ledger. Returns a summary dict.

    Union semantics: existing filenames absent from `entries` are preserved
    untouched. A filename whose recorded hash differs from the incoming one is a
    reissue — it is updated, and reported in summary["changed"] with its blast
    radius so the caller can warn loudly.
    """
    path = Path(path)
    existing = load(path)
    added, changed, unchanged = [], [], 0

    for name, (sha, size) in entries.items():
        prev = existing.get(name)
        if prev is None:
            added.append(name)
        elif prev[0] != sha:
            changed.append(blast_radius(name))
        else:
            unchanged += 1
            continue
        existing[name] = (sha, size)

    if not dry_run:
        df = pd.DataFrame(
            [{"filename": n, "sha256": s, "bytes": b} for n, (s, b) in existing.items()],
            columns=COLUMNS,
        ).sort_values("filename", ignore_index=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(path, index=False)

    return {"added": added, "changed": changed, "unchanged": unchanged,
            "total": len(existing)}


def hash_dir(pdf_dir: Path = PDF_DIR, only_missing: bool = False,
             path: Path = LEDGER_PATH) -> dict:
    """Hash PDFs in `pdf_dir` and return {filename: (sha256, bytes)}.

    only_missing=True skips files the ledger already covers (incremental use);
    False re-hashes everything, which is what detects a reissue or local corruption.
    """
    pdf_dir = Path(pdf_dir)
    if not pdf_dir.exists():
        return {}
    known = set(load(path)) if only_missing else set()
    out = {}
    for pdf in sorted(pdf_dir.glob("*.pdf")):
        if pdf.name in known:
            continue
        out[pdf.name] = (sha256_file(pdf), pdf.stat().st_size)
    return out
