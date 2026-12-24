# Source-PDF Provenance — Agreed Scope

**Date:** 2026-08-26 · **Status:** scoped, not implemented · **Estimated effort:** ~7h

Goal: every release row traceable to the exact gazette PDF and page it was parsed
from, so a third party can verify a row against the primary source.

---

## 1. Target columns

| Column | Source | Notes |
|--------|--------|-------|
| `gazette_pdf_url` | `data/manifest.csv` | Already stored; verified by construction |
| `gazette_page_start` | `02_parse.py` | Page the notice's `Vacancy VN-` marker sits on |
| `gazette_page_end` | `02_parse.py` | Last page the notice body reaches |
| `gazette_pdf_sha256` | hash of the archived PDF | See §6 on what this asserts |

`gazette_page` as a **scalar is not sufficient**. In a 2,124-notice sample, *every
notice spanned more than one page* — they average roughly three. A single number can
only mean "the page the notice starts on", and a reader who opens the PDF there and
does not find the whole ad will conclude the data is wrong. The start/end pair costs
nothing extra in the same change.

## 2. Page provenance is not structural

Page boundaries are destroyed today, deliberately and early: `strip_page_headers()`
removes the `Page N of M` footers and then does `text.replace('\x0c','')`, both
**before** `split_notices()`. Nothing downstream can see a page.

The notice-splitting logic is not what destroys them, and the cleaner does not need to
change. Verified approach:

1. Split the raw `pdftotext` output on `\f`.
2. Feed each page through `strip_page_headers` **unchanged**, with its `\f` restored.
3. Concatenate, recording each page's start offset.
4. Map each `Vacancy VN-` offset to a page by bisect.

**Result: byte-identical cleaned text on 250/250 PDFs**, spanning all four gazette
kinds (daily, weekly_vacancy, weekly_old, outcome) and every year 2020–2026. Zero
regex changes; zero risk to existing parsed values.

Remaining work is threading: `split_notices` must return offsets (currently
`re.split`, would become `finditer`), then page flows through `parse_notice` → raw
parquet → `col_order` in `03_normalise.py` → release.

Re-run the equivalence check across the full corpus, not just the 250 sampled, before
writing the real change.

## 3. URL construction — no reconstruction needed

`01_download.py` already records the URL in `data/manifest.csv`, and `status=downloaded`
means that exact URL returned the bytes. URLs are therefore verified by construction.

The apparent `++-+` oddity is not an inconsistency: `_encode()` is
`BASE_URL + filename.replace(" ", "+")`, and post-2023 weekly filenames contain a
**double space** before the dash. Deterministic.

Join the raw parquet to the manifest on `(gazette_id, gazette_date, gazette_type)` —
**verified unique**, zero collisions. The raw parquet carries no filename column, so
this triple is the join key.

## 4. Order of work — two phases

**Phase 1 — URL + sha256. No re-parse.** Backfills by manifest join; hashing the whole
corpus takes ~2s. Ship as its own MINOR release.

**Phase 2 — pages. Requires a full re-parse**, which is cheap: `02_parse.py batch --full`
is ~3.4 minutes for the whole corpus.

> **`--full` requires `r2_sync.py reconcile --all` first.** `--full` clears `parse_log.csv` and
> reparses *only what is in `data/pdfs/`*. Any PDF absent locally is silently dropped
> from the dataset. Make `reconcile --all` a mandatory first step and diff row counts before
> and after.

## 5. Schema and contract

Columns land in `06_build_release.py` (manifest join for URL/hash; page arrives from the
parquet). `03_normalise.py`'s `col_order` appends unlisted columns rather than dropping
them, so it degrades gracefully — but add them for correct ordering.

`validation.py` should gain: non-null URL coverage, `gazette_page_start >= 1`,
`end >= start`, and page ≤ the PDF's page count.

Under the `dataset_version` policy this is **MINOR** (new columns). Docs to update:
data dictionary column table, README caveat paragraph, CHANGELOG.

## 6. What the hash asserts — two lines for the eventual docs

> `gazette_pdf_sha256` pins **the artefact that was parsed**, not what APSC currently
> serves. A mismatch against a fresh download means the source was reissued — a finding
> about the source, not a defect in the dataset.

> A recorded hash verifies **a download, not a rebuild**. `csv.gz` embeds the write time
> in its gzip header and the parquet embeds `git_sha` and `build_timestamp_utc` in its
> schema metadata, so neither file is byte-reproducible across builds.

Verification tiers differ and are not interchangeable. As at 2026-08-26, of 2,143
archived PDFs: **257** were re-fetched from APSC and hash-matched the same day (247×2020,
7 recovered, 3 newly downloaded); **1,873** are ETag-verified R2 ≡ local, which proves the
two copies agree but not that their shared ancestor was faithful; **13** were CI-stamped at
upload and never re-verified. `data/pdf_sha256.csv` holds the local-side baseline for
re-running tier-1 verification on any subset.
