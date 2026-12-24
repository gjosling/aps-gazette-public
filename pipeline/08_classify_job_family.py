#!/usr/bin/env python3
"""
08_classify_job_family.py — Classify APS vacancies into APSC 2025 Job Families.

Uses the synchronous Messages API for small runs (<1000 rows) and the Batch API
for bulk runs. Override with --sync or --batch.

Source of truth for classification data is data/job_family_classifications.parquet,
which is persisted to private R2 across CI runs. The release parquet receives only
the three public columns (job_family, job_family_confidence, job_family_secondary).
Audit columns (model, prompt version, raw response, timestamp, input hash) stay in the
classifications file only.

A classification is paid for once
---------------------------------
- An existing result is kept, also after a full reparse. A row is classified again only if
  its input changed materially (see materially_changed) or its result was null.
- A notice whose gazette_id changes, because its weekly issue has another PS number than
  its daily one, takes over the result that it has under the old gazette_id.
- data/job_family_batches.json records each batch: an intent before it is submitted, its id
  directly after, and the rows and input hashes it holds. A later run collects an open batch
  and never submits its rows again. Batch results stay available for 29 days.
- Synchronous results are saved every 50 rows.
- With --persist, each of these points is also saved to R2, so a stopped runner loses at
  most 50 synchronous results.

A run that ends with unclassified rows still writes the release. 10_check_release.py then
withholds it, and the next run continues.

Usage:
    uv run python pipeline/08_classify_job_family.py [--dry-run] [--reclassify] [--sample N]
    uv run python pipeline/08_classify_job_family.py --agency "Australian Taxation Office" --year 2025
    uv run python pipeline/08_classify_job_family.py --batch   # force Batch API
    uv run python pipeline/08_classify_job_family.py --sync    # force synchronous API
"""

import argparse
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import anthropic
import pandas as pd
from dotenv import load_dotenv

ROOT = Path(__file__).parent.parent
load_dotenv(ROOT / ".env")

# release_io is a legal module name; make it importable by adding the pipeline/
# dir to sys.path (the numerically-prefixed pipeline scripts can't be).
sys.path.insert(0, str(Path(__file__).resolve().parent))
import release_io

PARQUET_PATH          = Path("data/release/aps_gazette_vacancies.parquet")
CSV_PATH              = Path("data/release/aps_gazette_vacancies.csv.gz")
CLASSIFICATIONS_PATH  = Path("data/job_family_classifications.parquet")
OVERRIDES_PATH        = Path("data/job_family_overrides.csv")
PROMPT_PATH           = Path("prompts/job_family_system.txt")
PROMPT_VERSIONS_PATH  = Path("prompts/versions.json")
BATCHES_PATH          = Path("data/job_family_batches.json")

VALID_JOB_FAMILIES = {
    "ACCOUNTING_AND_FINANCE",
    "BUSINESS_AND_ORGANISATIONAL_MANAGEMENT",
    "COMMUNICATIONS_AND_ENGAGEMENT",
    "COMPLIANCE_AND_REGULATION",
    "DATA_AND_RESEARCH",
    "ENGINEERING_AND_TECHNICAL",
    "HEALTH",
    "HUMAN_RESOURCES",
    "ICT_AND_DIGITAL",
    "INTELLIGENCE_AND_INFORMATION_MANAGEMENT",
    "LEGAL_AND_PARLIAMENTARY",
    "POLICY",
    "PORTFOLIO_PROGRAM_AND_PROJECT_MANAGEMENT",
    "SCIENCE",
    "SERVICE_DELIVERY",
    "TRADES_AND_LABOUR",
}

MODEL            = "claude-sonnet-4-6"
MAX_DESC         = 3000
MAX_TOKENS       = 600
BATCH_SIZE       = 10_000  # default; overridable with --batch-size
POLL_INTERVAL    = 60
POLL_TIMEOUT     = 2_400  # then the batch stays open and the next run collects it
SAVE_EVERY       = 50     # synchronous results between two saves
MATERIAL_CHARS   = 500    # see materially_changed
PROMPT_VERSION   = "2025-v2"
SYNC_THRESHOLD   = 1000   # use sync API when classifying fewer than this many rows

# All columns stored in the classifications file (internal / private R2).
# job_family_prompt_sha256 is private-only — deliberately NOT in PUBLIC_COLS.
ALL_CLASSIFICATION_COLS = [
    "job_family",
    "job_family_confidence",
    "job_family_secondary",
    "job_family_model",
    "job_family_prompt_version",
    "job_family_prompt_sha256",
    "job_family_raw_response",
    "job_family_classified_at",
    "job_family_input_sha256",
    "job_family_input_chars",
    "job_family_input_basis",   # "classified": hash of the paid input. "backfilled": hash of
                                # the input at the first build that recorded hashes.
]

# Subset written into the public release parquet
PUBLIC_COLS = [
    "job_family",
    "job_family_confidence",
    "job_family_secondary",
]

_BRANCH_SKIP = {"", "nan", "none", "various", "na", "n/a"}


# ---------------------------------------------------------------------------
# Integrity gates
# ---------------------------------------------------------------------------

def prompt_file_sha256() -> str:
    """sha256 of the committed prompt file."""
    return hashlib.sha256(PROMPT_PATH.read_bytes()).hexdigest()


def enforce_prompt_version() -> str:
    """Require prompts/job_family_system.txt to match the hash registered for
    PROMPT_VERSION in prompts/versions.json. Returns the verified hash; exits 1
    on any mismatch, so an edit to the prompt without a version bump can never
    silently change classifications."""
    if not PROMPT_PATH.exists():
        print(f"ERROR: {PROMPT_PATH} not found", file=sys.stderr)
        sys.exit(1)
    if not PROMPT_VERSIONS_PATH.exists():
        print(f"ERROR: {PROMPT_VERSIONS_PATH} not found", file=sys.stderr)
        sys.exit(1)
    try:
        registry = json.loads(PROMPT_VERSIONS_PATH.read_text())
    except json.JSONDecodeError as exc:
        print(f"ERROR: could not parse {PROMPT_VERSIONS_PATH}: {exc}", file=sys.stderr)
        sys.exit(1)
    actual = prompt_file_sha256()
    expected = registry.get(PROMPT_VERSION)
    if expected != actual:
        print(
            "ERROR: prompt file changed without a version bump — "
            "add the new version+hash to prompts/versions.json and bump PROMPT_VERSION.\n"
            f"  PROMPT_VERSION       = {PROMPT_VERSION}\n"
            f"  registered  sha256   = {expected}\n"
            f"  {PROMPT_PATH} sha256 = {actual}",
            file=sys.stderr,
        )
        sys.exit(1)
    return actual


def _load_override_keys() -> set[str]:
    """`gazette_id||vacancy_no` keys pinned by the overrides CSV (empty if absent)."""
    if not OVERRIDES_PATH.exists():
        return set()
    ov = pd.read_csv(OVERRIDES_PATH, dtype=str)
    return set(ov["gazette_id"].astype(str) + "||" + ov["vacancy_no"].astype(str))


def check_collisions(df: pd.DataFrame, clf: pd.DataFrame) -> None:
    """Collision tripwire: fail the build the day (gazette_id, vacancy_no) ever
    stops identifying exactly one vacancy. gazette_id (PS1…PS52) repeats every
    year and APSC could reuse a vacancy_no across a year boundary, which would
    silently join an old label onto a new row. Zero collisions in six years of
    data — this is a loud latent-risk guard, not an active fix. If it fires,
    re-key the classification join (with a real collision in hand to design
    against). Two cheap groupby checks, run every build."""
    dup = clf.groupby(["gazette_id", "vacancy_no"]).size()
    dup = dup[dup > 1]
    if len(dup):
        ex = ", ".join(f"{g}/{v}" for g, v in dup.index[:5])
        print(f"ERROR: collision tripwire — {CLASSIFICATIONS_PATH.name} has "
              f"{len(dup)} duplicated (gazette_id, vacancy_no) key(s): {ex}",
              file=sys.stderr)
        sys.exit(1)
    years = pd.to_datetime(df["gazette_date"], errors="coerce").dt.year
    span = (
        pd.DataFrame({
            "gazette_id": df["gazette_id"].astype(str),
            "vacancy_no": df["vacancy_no"].astype(str),
            "year":       years,
        })
        .dropna(subset=["year"])
        .groupby(["gazette_id", "vacancy_no"])["year"].nunique()
    )
    span = span[span > 1]
    if len(span):
        ex = ", ".join(f"{g}/{v}" for g, v in span.index[:5])
        print(f"ERROR: collision tripwire — {len(span)} (gazette_id, vacancy_no) "
              f"key(s) span >= 2 gazette years in the release: {ex}. The join key "
              f"no longer identifies one vacancy; re-key before continuing.",
              file=sys.stderr)
        sys.exit(1)


# ---------------------------------------------------------------------------
# Prompt helpers
# ---------------------------------------------------------------------------

def build_user_prompt(row: pd.Series) -> str:
    parts = [
        f"Job Title: {row['job_title']}",
        f"Classification Level: {row['classification_code']}",
        f"Organisational Unit: {row['division']}",
    ]

    branch = row.get("branch")
    if pd.notna(branch) and str(branch).strip().lower() not in _BRANCH_SKIP:
        parts.append(f"Branch: {branch}")

    parts.append(f"Description:\n{description_input(row)}")

    return "\n".join(parts)


def description_input(row) -> str:
    for col in ("description_clean", "duties_text"):
        value = row.get(col)
        if pd.notna(value) and str(value).strip():
            return str(value)[:MAX_DESC]
    return ""


def row_key(row) -> str:
    return f"{row['gazette_id']}||{row['vacancy_no']}"


def input_fields(row) -> dict:
    return {
        "job_family_input_sha256": hashlib.sha256(build_user_prompt(row).encode()).hexdigest(),
        "job_family_input_chars":  len(description_input(row)),
    }


def materially_changed(old_chars, new_chars: int) -> bool:
    """True if the description that the model reads grew or shrank by half or more, and by
    at least MATERIAL_CHARS.

    A different hash alone is not enough: redaction and the boilerplate filter change a few
    words in thousands of old rows at each build, and a new label for those would cost money
    and add noise."""
    if old_chars is None or pd.isna(old_chars):
        return False
    old, new = int(old_chars), int(new_chars)
    return abs(new - old) >= MATERIAL_CHARS and max(old, new) >= 2 * min(old, new)


def make_custom_id(gazette_id: str, vacancy_no: str) -> str:
    raw = f"{gazette_id}_{vacancy_no}"
    return re.sub(r"[^a-zA-Z0-9_-]", "_", str(raw).strip())[:64]


# ---------------------------------------------------------------------------
# Response parsing
# ---------------------------------------------------------------------------

def parse_response(text: str) -> tuple[str | None, str | None, str | None]:
    cleaned = re.sub(r"^```(?:json)?\s*", "", text.strip())
    cleaned = re.sub(r"\s*```$", "", cleaned.strip())
    # Try full string first, then every {...} object found in the text.
    # The model sometimes self-corrects by emitting a second JSON block after
    # chain-of-thought, so we scan all candidates and return the LAST one that
    # contains a valid job_family (earlier blocks may have hallucinated names).
    candidates = [cleaned] + [m.group(0) for m in re.finditer(r"\{[^{}]+\}", cleaned, re.DOTALL)]
    best: tuple[str | None, str | None, str | None] | None = None
    for s in candidates:
        try:
            data = json.loads(s)
            family = data.get("job_family") or None
            if family is not None and family not in VALID_JOB_FAMILIES:
                family = None
            result = (
                family,
                data.get("confidence") or None,
                data.get("secondary_family") or None,
            )
            # Always keep the latest successfully-parsed result; prefer one with a valid family.
            if best is None or family is not None:
                best = result
        except json.JSONDecodeError:
            continue
    return best if best is not None else (None, None, None)


# ---------------------------------------------------------------------------
# Batch API
# ---------------------------------------------------------------------------

def load_batches() -> list[dict]:
    return json.loads(BATCHES_PATH.read_text()) if BATCHES_PATH.exists() else []


def save_batches(batches: list[dict]) -> None:
    tmp = BATCHES_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(batches) + "\n")
    tmp.replace(BATCHES_PATH)


def find_submitted(client, record: dict, known: set[str]) -> str | None:
    """Look for a batch that the API accepted although its id never reached us."""
    since = datetime.fromisoformat(record["created_at"]) - timedelta(minutes=5)
    matches = []
    for b in client.messages.batches.list(limit=100):
        if b.created_at < since:
            break                                   # the list starts with the newest
        c = b.request_counts
        size = c.processing + c.succeeded + c.errored + c.canceled + c.expired
        if b.id not in known and size == len(record["requests"]):
            matches.append(b.id)
    if len(matches) > 1:
        print(f"ERROR: {len(matches)} batches can be the one submitted at {record['created_at']}. "
              f"Add the right id to {BATCHES_PATH} by hand.", file=sys.stderr)
        sys.exit(1)
    return matches[0] if matches else None


def submit_batch(client, requests: list, record: dict, batches: list[dict], persist) -> None:
    """Submit one batch and record it. The intent is saved first, so a batch cannot be lost
    between the API call and the save. The SDK's own retries are off for the same reason."""
    batches.append(record)
    save_batches(batches)
    persist()
    for attempt in range(3):
        try:
            record["id"] = client.with_options(max_retries=0).messages.batches.create(requests=requests).id
        except Exception as exc:
            print(f"  Batch submit failed: {type(exc).__name__}")
            time.sleep(5 * 2 ** attempt)
            record["id"] = find_submitted(client, record, {b["id"] for b in batches if b["id"]})
        if record["id"]:
            break
    if not record["id"]:
        batches.remove(record)
        save_batches(batches)
        persist()
        print("  Batch not submitted after 3 attempts. The next run tries again.", file=sys.stderr)
        return
    record["status"] = "open"
    save_batches(batches)
    persist()
    print(f"  Submitted {record['id']} ({len(requests)} requests)")


def collect_batches(client, batches: list[dict], poll_timeout: int, on_results) -> set[str]:
    """Collect every open batch. Returns the keys that are still being processed."""
    for record in [b for b in batches if b["status"] == "submitting"]:
        record["id"] = find_submitted(client, record, {b["id"] for b in batches if b["id"]})
        if record["id"]:
            record["status"] = "open"
            print(f"  Found batch {record['id']} of an interrupted run")
        else:
            batches.remove(record)
        save_batches(batches)

    deadline = time.time() + poll_timeout
    while True:
        for record in [b for b in batches if b["status"] == "open"]:
            batch = client.messages.batches.retrieve(record["id"])
            c = batch.request_counts
            print(f"  {record['id']}: {batch.processing_status} "
                  f"({c.processing} processing / {c.succeeded} done / {c.errored} errors)")
            if batch.processing_status != "ended":
                continue
            if batch.archived_at is not None:
                print(f"  ::warning::results of {record['id']} are no longer available")
                record["status"] = "lost"
            else:
                on_results(retrieve_batch_results(client, record))
                record["status"] = "done"
            save_batches(batches)
        still_open = [b for b in batches if b["status"] == "open"]
        if not still_open or time.time() >= deadline:
            break
        time.sleep(min(POLL_INTERVAL, max(1, deadline - time.time())))
    return {"||".join(v[:2]) for b in still_open for v in b["requests"].values()}


def sync_classify(
    client: anthropic.Anthropic,
    to_classify: pd.DataFrame,
    system_prompt: str,
    prompt_sha256: str,
    on_results,
) -> None:
    """Classify rows one at a time using the synchronous Messages API.

    Calls on_results with every SAVE_EVERY results."""
    results: dict[tuple[str, str], dict] = {}
    total = len(to_classify)
    n_ok = n_skip = 0

    for i, (_, row) in enumerate(to_classify.iterrows()):
        if len(results) >= SAVE_EVERY:
            on_results(results)
            results = {}
        if i % 50 == 0:
            print(f"  {i}/{total} processed ({n_ok} ok, {n_skip} skipped) ...")

        gid = str(row["gazette_id"])
        vno = str(row["vacancy_no"])

        raw = None
        for attempt in range(3):
            try:
                msg = client.messages.create(
                    model=MODEL,
                    max_tokens=MAX_TOKENS,
                    temperature=0,
                    system=[{
                        "type": "text",
                        "text": system_prompt,
                        "cache_control": {"type": "ephemeral"},
                    }],
                    messages=[{"role": "user", "content": build_user_prompt(row)}],
                )
                raw = msg.content[0].text.strip() if msg.content else ""
                break
            except Exception as exc:
                wait = 5 * (2 ** attempt)
                if attempt < 2:
                    print(f"  API error ({exc}); retrying in {wait}s ...")
                    time.sleep(wait)
                else:
                    print(f"  Skipping {gid}/{vno} after 3 failed attempts: {exc}")
                    n_skip += 1

        if raw is None:
            continue

        family, confidence, secondary = parse_response(raw)
        n_ok += 1
        results[(gid, vno)] = {
            "job_family":                family,
            "job_family_confidence":     confidence,
            "job_family_secondary":      secondary,
            "job_family_model":          MODEL,
            "job_family_prompt_version": PROMPT_VERSION,
            "job_family_prompt_sha256":  prompt_sha256,
            "job_family_raw_response":   raw,
            "job_family_classified_at":  datetime.now(timezone.utc).isoformat(),
            "job_family_input_basis":    "classified",
            **input_fields(row),
        }

    if results:
        on_results(results)
    print(f"  {total}/{total} processed ({n_ok} ok, {n_skip} skipped)")


def retrieve_batch_results(client, record: dict) -> dict[tuple[str, str], dict]:
    """Return {(gazette_id, vacancy_no): full classification fields} for one ended batch."""
    results: dict[tuple[str, str], dict] = {}
    n_err = n_parse_fail = 0
    for result in client.messages.batches.results(record["id"]):
        request = record["requests"].get(result.custom_id)
        if request is None:
            continue
        gid, vno, sha, chars = request
        if result.result.type != "succeeded":
            n_err += 1          # no result is stored, so a later run classifies the row
            continue
        content = result.result.message.content
        raw = content[0].text.strip() if content else ""
        family, confidence, secondary = parse_response(raw)
        n_parse_fail += family is None
        results[(gid, vno)] = {
            "job_family":                family,
            "job_family_confidence":     confidence,
            "job_family_secondary":      secondary,
            "job_family_model":          record["model"],
            "job_family_prompt_version": record["prompt_version"],
            "job_family_prompt_sha256":  record["prompt_sha256"],
            "job_family_raw_response":   raw,
            "job_family_classified_at":  datetime.now(timezone.utc).isoformat(),
            "job_family_input_basis":    "classified",
            "job_family_input_sha256":   sha,
            "job_family_input_chars":    chars,
        }
    print(f"  {record['id']}: {len(results)} ok, {n_err} API errors, {n_parse_fail} parse failures")
    return results


# ---------------------------------------------------------------------------
# Classifications file
# ---------------------------------------------------------------------------

def merge_results(clf: pd.DataFrame, results: dict) -> pd.DataFrame:
    """Add results, each replacing an older row of the same key, and write the file."""
    if results:
        new_rows = pd.DataFrame([
            {"gazette_id": gid, "vacancy_no": vno, **fields}
            for (gid, vno), fields in results.items()
        ])
        keys = clf["gazette_id"].astype(str) + "||" + clf["vacancy_no"].astype(str)
        new_keys = set(new_rows["gazette_id"] + "||" + new_rows["vacancy_no"])
        clf = pd.concat([clf[~keys.isin(new_keys)], new_rows], ignore_index=True)
    for col in ALL_CLASSIFICATION_COLS:
        if col not in clf.columns:
            clf[col] = None
    clf["job_family_input_chars"] = clf["job_family_input_chars"].astype("Int64")
    CLASSIFICATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = CLASSIFICATIONS_PATH.with_suffix(".tmp")
    clf.to_parquet(tmp, index=False)
    tmp.replace(CLASSIFICATIONS_PATH)
    return clf


def plan(df: pd.DataFrame, clf: pd.DataFrame, override_keys: set[str]) -> tuple:
    """Decide what must be classified, without any API call.

    Returns (keys to classify, clf). clf has the input hash of every row of the release
    and the results taken over from an older gazette_id."""
    clf = clf.copy()
    for col in ALL_CLASSIFICATION_COLS:
        if col not in clf.columns:
            clf[col] = None
    clf = clf.astype({c: object for c in ALL_CLASSIFICATION_COLS})
    old = {f"{r['gazette_id']}||{r['vacancy_no']}": r for r in clf.to_dict("records")}
    by_vacancy: dict[str, list[dict]] = {}
    for r in old.values():
        if pd.notna(r["job_family"]) and pd.notna(r["job_family_classified_at"]):
            by_vacancy.setdefault(str(r["vacancy_no"]), []).append(r)

    needed, taken, n_changed, n_backfilled = [], [], 0, 0
    cols = ["gazette_id", "vacancy_no", "job_title", "classification_code", "division",
            "branch", "description_clean", "duties_text", "first_gazetted_date"]
    for row in df[[c for c in cols if c in df.columns]].to_dict("records"):
        key, now = row_key(row), input_fields(row)
        have = old.get(key)
        if key in override_keys:
            continue
        if have is not None and pd.notna(have["job_family"]):
            if pd.isna(have["job_family_input_sha256"]):
                have.update(now, job_family_input_basis="backfilled")
                n_backfilled += 1
            elif materially_changed(have["job_family_input_chars"], now["job_family_input_chars"]):
                n_changed += 1
                needed.append(key)
            continue
        # A number that APSC used again in a later year would have an older result, so the
        # result must be from after this notice first appeared.
        same = [r for r in by_vacancy.get(str(row["vacancy_no"]), [])
                if str(r["job_family_classified_at"])[:10] >= str(row.get("first_gazetted_date"))[:10]
                and not materially_changed(r["job_family_input_chars"], now["job_family_input_chars"])]
        if have is None and same:
            latest = max(same, key=lambda r: str(r["job_family_classified_at"]))
            taken.append({**latest, "gazette_id": str(row["gazette_id"])})
        else:
            needed.append(key)
    print(f"Input hash recorded for {n_backfilled:,} older results")
    print(f"Results taken over from an older gazette_id: {len(taken):,}")
    print(f"Classified again because the input changed materially: {n_changed:,}")
    return needed, pd.DataFrame(list(old.values()) + taken, columns=clf.columns)


# ---------------------------------------------------------------------------
# Release parquet helpers
# ---------------------------------------------------------------------------

def insert_public_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Place PUBLIC_COLS immediately after duties_text (or description_clean)."""
    base = [c for c in df.columns if c not in PUBLIC_COLS]
    for anchor in ("duties_text", "description_clean"):
        if anchor in base:
            pos = base.index(anchor) + 1
            break
    else:
        pos = len(base)
    ordered = base[:pos] + PUBLIC_COLS + base[pos:]
    return df[ordered]


def join_and_write_release(df: pd.DataFrame, clf: pd.DataFrame) -> None:
    """Join PUBLIC_COLS from clf onto df and write the release parquet + csv.gz."""
    for col in PUBLIC_COLS:
        if col in df.columns:
            df = df.drop(columns=[col])

    clf_public = (
        clf[["gazette_id", "vacancy_no"] + PUBLIC_COLS]
        .copy()
        .assign(
            gazette_id=clf["gazette_id"].astype(str),
            vacancy_no=clf["vacancy_no"].astype(str),
        )
    )

    df = df.copy()
    df["gazette_id"] = df["gazette_id"].astype(str)
    df["vacancy_no"] = df["vacancy_no"].astype(str)

    df = df.merge(clf_public, on=["gazette_id", "vacancy_no"], how="left")
    df = insert_public_cols(df)

    print("\n=== WRITE RELEASE ===")
    n_classified = df["job_family"].notna().sum()
    print(f"  job_family populated: {n_classified:,} / {len(df):,} rows")
    release_io.write_release(df, "08_classify_job_family")
    print(f"  Written: {PARQUET_PATH}")
    print(f"  Written: {CSV_PATH}")


# ---------------------------------------------------------------------------
# Main run
# ---------------------------------------------------------------------------

def make_client() -> anthropic.Anthropic:
    if not os.environ.get("ANTHROPIC_API_KEY"):
        print("ERROR: ANTHROPIC_API_KEY not set", file=sys.stderr)
        sys.exit(1)
    return anthropic.Anthropic()


def run(
    dry_run: bool = False,
    reclassify: bool = False,
    sample: int | None = None,
    agency: str | None = None,
    year: int | None = None,
    mode: str = "auto",
    batch_size: int = BATCH_SIZE,
    persist_to_r2: bool = False,
    no_paid_requests: bool = False,
    poll_timeout: int = POLL_TIMEOUT,
) -> None:
    print("=== 08 CLASSIFY JOB FAMILY ===")

    # --- Prompt-integrity gate ---
    # Refuse to run if the prompt file changed without a version bump. Runs before
    # any load and before the --dry-run early return, so the negative test
    # (edit the prompt → exit 1) fires even in --dry-run.
    prompt_sha256 = enforce_prompt_version()
    print(f"Prompt {PROMPT_VERSION} verified (sha256 {prompt_sha256[:12]}…)")

    # --- Load release parquet ---
    if not PARQUET_PATH.exists():
        print(f"ERROR: {PARQUET_PATH} not found", file=sys.stderr)
        sys.exit(1)
    df = pd.read_parquet(PARQUET_PATH)
    print(f"Loaded {len(df):,} rows from {PARQUET_PATH}")

    # --- Load or create classifications file ---
    if CLASSIFICATIONS_PATH.exists():
        clf = pd.read_parquet(CLASSIFICATIONS_PATH)
        print(f"Loaded {len(clf):,} existing classifications from {CLASSIFICATIONS_PATH}")
    else:
        clf = pd.DataFrame(columns=["gazette_id", "vacancy_no"] + ALL_CLASSIFICATION_COLS)
        print("No existing classifications file — starting fresh.")

    # --- Handle --reclassify ---
    if reclassify:
        if agency is None and year is None:
            n_existing = len(clf)
            clf = pd.DataFrame(columns=clf.columns)
            print(f"--reclassify: cleared all {n_existing:,} existing classifications")
        else:
            # Build the set of keys to remove using the release parquet as the filter source
            filter_df = df.copy()
            if agency is not None:
                filter_df = filter_df[
                    filter_df["agency_canonical"].str.contains(agency, case=False, na=False)
                ]
            if year is not None:
                filter_df = filter_df[
                    pd.to_datetime(filter_df["gazette_date"], errors="coerce").dt.year == year
                ]
            keys_to_remove = set(
                filter_df["gazette_id"].astype(str) + "||" + filter_df["vacancy_no"].astype(str)
            )
            clf_keys = clf["gazette_id"].astype(str) + "||" + clf["vacancy_no"].astype(str)
            n_existing = clf_keys.isin(keys_to_remove).sum()
            clf = clf[~clf_keys.isin(keys_to_remove)].copy()
            print(f"--reclassify: cleared {n_existing:,} classifications matching filters")

    # --- Collision tripwire (runs every build, incl. --dry-run) ---
    check_collisions(df, clf)

    def persist() -> None:
        if persist_to_r2:
            import r2_sync
            r2_sync.push_state("classification")

    def on_results(results: dict) -> None:
        nonlocal clf
        clf = merge_results(clf, results)
        persist()

    # --- Collect what an earlier run already paid for ---
    client = None
    batches = load_batches()
    pending: set[str] = set()
    if any(b["status"] in ("submitting", "open") for b in batches):
        if dry_run or no_paid_requests:
            print("Open batches exist. A real run collects them first.")
        else:
            client = make_client()
            print("\n=== COLLECT OPEN BATCHES ===")
            pending = collect_batches(client, batches, poll_timeout, on_results)

    # --- Determine unclassified rows ---
    # Rows whose job_family parsed to null count as unclassified and are tried again,
    # unless the key is pinned by the overrides CSV.
    needed, clf = plan(df, clf, _load_override_keys())
    df_keys = df["gazette_id"].astype(str) + "||" + df["vacancy_no"].astype(str)
    to_classify = df[df_keys.isin(set(needed) - pending)].copy()
    print(f"Rows needing classification: {len(to_classify):,}  "
          f"({len(df) - len(needed):,} already classified, {len(set(needed) & pending):,} in an open batch)")

    # --- Apply optional filters ---
    if agency is not None:
        mask = to_classify["agency_canonical"].str.contains(agency, case=False, na=False)
        to_classify = to_classify[mask]
        print(f"--agency filter '{agency}': {len(to_classify):,} rows")

    if year is not None:
        mask = pd.to_datetime(to_classify["gazette_date"], errors="coerce").dt.year == year
        to_classify = to_classify[mask]
        print(f"--year filter {year}: {len(to_classify):,} rows")

    if sample is not None:
        to_classify = to_classify.head(sample)
        print(f"--sample {sample}: classifying first {len(to_classify)} rows")

    # --- Decide API mode ---
    if mode == "auto":
        use_sync = len(to_classify) < SYNC_THRESHOLD
    else:
        use_sync = (mode == "sync")

    n_batches = (len(to_classify) + batch_size - 1) // batch_size if not to_classify.empty else 0
    if to_classify.empty:
        print("Nothing to classify.")
    elif use_sync:
        print(f"Mode: sync (synchronous Messages API)")
    else:
        print(f"Mode: batch  —  will submit {n_batches} batch(es) of up to {batch_size:,} requests each")

    if dry_run:
        print("\n--dry-run: skipping API calls and file writes.")
        return
    if no_paid_requests and not to_classify.empty:
        print(f"Stopped: {len(to_classify):,} notices need a paid request, and --no-paid-requests is set.",
              file=sys.stderr)
        sys.exit(1)
    clf = merge_results(clf, {})      # the hashes and the results taken over

    # --- Classify new rows ---
    if not to_classify.empty:
        if not PROMPT_PATH.exists():
            print(f"ERROR: {PROMPT_PATH} not found", file=sys.stderr)
            sys.exit(1)
        system_prompt = PROMPT_PATH.read_text()

        client = client or make_client()
        if use_sync:
            print("\n=== CLASSIFY (SYNC) ===")
            sync_classify(client, to_classify, system_prompt, prompt_sha256, on_results)
        else:
            print("\n=== SUBMIT BATCHES ===")
            for batch_num in range(n_batches):
                chunk = to_classify.iloc[batch_num * batch_size : (batch_num + 1) * batch_size]
                requests, held = [], {}
                for _, row in chunk.iterrows():
                    cid = make_custom_id(str(row["gazette_id"]), str(row["vacancy_no"]))
                    fields = input_fields(row)
                    held[cid] = [str(row["gazette_id"]), str(row["vacancy_no"]),
                                 fields["job_family_input_sha256"], fields["job_family_input_chars"]]
                    requests.append({
                        "custom_id": cid,
                        "params": {
                            "model": MODEL,
                            "max_tokens": MAX_TOKENS,
                            "temperature": 0,
                            "system": [{
                                "type": "text",
                                "text": system_prompt,
                                "cache_control": {"type": "ephemeral"},
                            }],
                            "messages": [{"role": "user", "content": build_user_prompt(row)}],
                        },
                    })
                submit_batch(client, requests, {
                    "id": None, "status": "submitting",
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "model": MODEL, "prompt_version": PROMPT_VERSION,
                    "prompt_sha256": prompt_sha256, "requests": held,
                }, batches, persist)
            print("\n=== COLLECT BATCHES ===")
            collect_batches(client, batches, poll_timeout, on_results)
    persist()

    done = clf.loc[clf["job_family"].notna(), ["gazette_id", "vacancy_no"]].astype(str)
    left = set(df_keys) - set(done["gazette_id"] + "||" + done["vacancy_no"]) - _load_override_keys()
    print(f"Classifications file: {len(clf):,} rows. Release rows without a result: {len(left):,}")
    if left:
        print(f"::warning::{len(left):,} notices are not classified yet. The next run continues.")

    # --- Apply manual overrides (survive reruns / R2 refreshes) ---
    if OVERRIDES_PATH.exists():
        overrides = pd.read_csv(OVERRIDES_PATH, dtype=str)
        overrides["gazette_id"] = overrides["gazette_id"].astype(str)
        overrides["vacancy_no"]  = overrides["vacancy_no"].astype(str)
        clf["gazette_id"] = clf["gazette_id"].astype(str)
        clf["vacancy_no"]  = clf["vacancy_no"].astype(str)
        override_keys = overrides["gazette_id"] + "||" + overrides["vacancy_no"]
        clf_keys_str  = clf["gazette_id"] + "||" + clf["vacancy_no"]
        clf = clf[~clf_keys_str.isin(override_keys)].copy()
        for col in ALL_CLASSIFICATION_COLS:
            if col not in overrides.columns:
                overrides[col] = None
        clf = pd.concat([clf, overrides[["gazette_id", "vacancy_no"] + ALL_CLASSIFICATION_COLS]], ignore_index=True)
        print(f"\nApplied {len(overrides)} manual override(s) from {OVERRIDES_PATH}")

    # --- Join classifications into release parquet ---
    join_and_write_release(df, clf)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Classify APS vacancies into APSC 2025 Job Families.",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="show how many rows need classification without calling the API",
    )
    parser.add_argument(
        "--reclassify", action="store_true",
        help="clear existing classifications (for matching rows if --agency/--year given) and re-run",
    )
    parser.add_argument(
        "--sample", type=int, metavar="N",
        help="classify only the first N unclassified rows (for testing)",
    )
    parser.add_argument(
        "--agency", metavar="NAME",
        help="classify only rows where agency_canonical contains NAME (case-insensitive)",
    )
    parser.add_argument(
        "--year", type=int, metavar="YEAR",
        help="classify only rows where gazette_date falls in YEAR",
    )
    parser.add_argument(
        "--batch-size", type=int, metavar="N", default=BATCH_SIZE,
        help=f"number of requests per batch (default: {BATCH_SIZE})",
    )
    parser.add_argument(
        "--no-paid-requests", action="store_true",
        help="stop if any notice needs a request to the API (for a rebuild from saved results)",
    )
    parser.add_argument(
        "--persist", action="store_true",
        help="save batch records and results to R2 as they arrive (production only)",
    )
    parser.add_argument(
        "--poll-timeout", type=int, metavar="SECS", default=POLL_TIMEOUT,
        help=f"stop waiting for a batch after this time (default: {POLL_TIMEOUT}); "
             f"the next run collects it",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--sync", dest="mode", action="store_const", const="sync",
        help="force synchronous Messages API (default for <1000 rows)",
    )
    mode_group.add_argument(
        "--batch", dest="mode", action="store_const", const="batch",
        help="force Batch API (default for >=1000 rows)",
    )
    parser.set_defaults(mode="auto")
    args = parser.parse_args()

    run(
        dry_run=args.dry_run,
        reclassify=args.reclassify,
        sample=args.sample,
        agency=args.agency,
        year=args.year,
        mode=args.mode,
        batch_size=args.batch_size,
        persist_to_r2=args.persist,
        no_paid_requests=args.no_paid_requests,
        poll_timeout=args.poll_timeout,
    )
