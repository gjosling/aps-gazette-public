# APS Gazette dataset changelog

Versioning: see the version policy in `pipeline/release_io.py`. Builds are further
identified by `build_timestamp_utc` and `git_sha` in the parquet metadata and the
`.meta.json` sidecar. Dated snapshots of published releases are kept under
`snapshots/` from July 2026 onward; earlier published versions were not archived.

## Pipeline changes (unversioned)

These affect the build process, not the dataset contract, so they carry no
dataset-version bump.

- **2026-07-06** — Build-time validation suite added; releases can no longer
  publish with failing checks.

- **2026-12-26** — Corrected the 22 dated copies of 2026-07-06 to 2026-10-30 (versions 1.3.0 to
  1.10.0). The earlier redaction left contact details in them. Each has a corrected copy,
  `snapshots/aps_gazette_vacancies-YYYYMMDD-r1.parquet`, with its own `.meta.json` and SHA-256.
  The original parquets are withdrawn from public access. Their `.meta.json` files stay, with
  `status` = `withdrawn` and the name of the corrected copy. Only text columns changed, in about 4,850 to
  5,030 descriptions per copy. Rows, `vacancy_no`, dates and all other columns are equal. The copies keep their
  `dataset_version` and do not have the parser and salary corrections of 1.11.0. **If you hold an
  original, replace it with the corrected copy or with 1.11.0.**

## 1.11.0

The publication date is the first `build_timestamp_utc` with this version.

Counts compare the offline candidate with the 30 October 2026 build of 1.10.0 (90,385 rows).

- **Fixed (privacy):** contact details that the earlier redaction missed. 5,623 more names of
  contact officers, 76 telephone numbers and 23 email addresses are replaced in
  `description`, and the same details in `description_clean` and `duties_text`. The name rule
  failed on "contact <name> on <number>", because it took the word after the name as part of
  it. Every text column is now covered: `agency`, `division` and `position_number` change in
  one row each, `agency_website` in seven. **The three earlier releases
  that were checked (1 July, 17 July and 30 October) have these details. Treat every earlier
  release and snapshot as affected.** See *Contact-detail redaction* in the data dictionary.
- **Fixed (parser):** 100 notices regain description text. 27 had no description, because the
  printed label "Job Description" was split across lines. In seven of these the whole notice was in
  `agency_website`. The others lost everything before a link in the body.
  `duties_text`, `description_clean` and `posting_kind` (4 rows) follow. `job_family` is unchanged.
- **Fixed (salary):** 412 rows. 375 regain a missing `salary_max`, nearly all with decimal
  amounts. 35 printed as "- $X" or with a placeholder start such as "$0 - $X" lose a false
  `salary_min` and gain `salary_max`. 2 lose only a placeholder `salary_min`.
- **Added (metadata only):** `schema_version`, `redaction_method_version` and
  `corpus_min_gazette_date`, in the parquet and `.meta.json`. No column is added or removed.
- **Unchanged:** rows, order, `vacancy_no`, `first_gazetted_date`, column names and types.
- **Fixed (privacy), second part:** the counts above are from the first redaction for 1.11.0
  (`2026-12-v2`). It left contact details in 203 more notices, mostly telephone numbers without an
  area code and the name of a second contact officer. They are replaced too (`2026-12-v3`). No build
  with the first redaction was published.
- **Pipeline:** a build fails if a contact detail is found. Validation check 11 looks for the
  same formats as the redaction. Check 12 (`contact_check.py`) is independent of it. Regression
  tests are in `tests/`.
- **Added:** `unresolved_gazette_dates` in the metadata. It lists dates whose retrieval failed, so an
  issue may exist for them.

## 1.10.0 — 2026-08-27

- **Added:** `gazette_pdf_url` and `gazette_pdf_sha256` — the source gazette PDF each
  row was parsed from, and the SHA-256 of that PDF as archived. Both are populated for
  **all 88,587 rows**, with no re-parse: the raw parquet is joined to `data/manifest.csv`
  on `(gazette_id, gazette_date, gazette_type)`, verified unique across the manifest and
  asserted at build time. The URL is not reconstructed — `01_download.py` records the URL
  it fetched, so `status=downloaded` means that exact URL returned those bytes. The
  relationship is many-to-one and heavily so after deduplication: **560 distinct PDFs**
  stand behind the release.
- **What the hash asserts.** It pins **the artefact that was parsed, not what APSC
  currently serves**: a mismatch against a fresh download means the source was reissued,
  which is a finding about the source rather than a defect in the dataset. And a recorded
  hash verifies **a download, not a rebuild** — `csv.gz` embeds the write time in its gzip
  header and the parquet embeds `git_sha` and `build_timestamp_utc` in its schema
  metadata, so neither release file is byte-reproducible across builds. See the data
  dictionary's *Verifying a row against the source PDF*.
- **Verification tiers, recomputed as at 2026-08-27** against current state rather than
  carried forward. Of 2,143 archived PDFs, in mutually exclusive tiers:

  | Tier | Count | What it establishes |
  |------|------:|---------------------|
  | Re-fetched from APSC and hash-matched | 260 | Fidelity to the source. 247 in the 2020-corpus exercise, plus 13 new in this release's spot-check (15 rows sampled across every year and gazette type; 2 fell in the earlier set). |
  | Agree with the frozen 2026-08-26 local baseline | 1,833 | Two copies agree — not that their shared ancestor was faithful. Computed before the archive was re-pulled, so independent of R2. |
  | Post-baseline, CI-stamped at upload | 50 | Never independently re-verified. Late June 2026 onward. |

  Separately, and cross-cutting: **all 2,143** R2 objects now carry a `sha256` stamp and
  every stamp matches the archived bytes — the stamp-in-place work of the previous release
  completed that coverage, which the 2026-08-25 note (257 / 1,873 / 13) predates. Note this
  particular check is close to circular after a `pull-pdfs`, since it compares R2's stamp
  against bytes pulled from R2; the load-bearing independent evidence is the 1,833-file
  agreement with the committed baseline. Ten further APSC re-fetches recorded on 2026-08-25
  (7 recovered, 3 newly downloaded) are not separately identifiable in the committed
  baseline file, so tier 1 is a floor: 270 if those are included.
- **Unchanged:** no existing value moved. Against
  `snapshots/aps_gazette_vacancies-20260826.parquet` (88,587 rows, 35 columns, read from
  the file), the rebuild is identical on **all 35 pre-existing columns — zero cells
  changed** — with the same row count and the same `vacancy_no` multiset.
  `description_clean` is among them: the corpus did not grow, so the corpus-wide
  retroactive boilerplate pass that moved 143 rows at 1.9.0 reproduced exactly.
- **Pipeline:** new `data/pdf_hashes.csv` hash ledger, maintained as pipeline state
  (pulled, pushed and snapshotted with the manifest and parse log) because CI discards
  PDFs when the runner exits. Distinct from the frozen `data/pdf_sha256.csv` baseline,
  which the pipeline never writes. New `validation.py` check 10 blocks publication on a
  null or malformed URL, a malformed hash, more than one source PDF behind a single
  gazette, or any row missing a hash (`max_missing_pdf_sha256`, armed at 0).

## 1.9.0 — 2026-08-26
- **Fixed:** version 1.8.0, published 2026-08-25, contained **87,801 rows —
  694 fewer than the 88,495 published on 21 August**. Five weeks of gazette notices
  (27 July – 21 August 2026) were absent from it. The cause was a local pipeline run
  pushed from a working copy whose state was five weeks stale: `r2_sync.py push`
  compares local and remote checksums to decide whether bytes differ, but has no
  notion of which side is newer, so the stale local `manifest.csv`, `parse_log.csv`
  and raw parquet overwrote the newer CI-built state, and the release was rebuilt and
  published from the truncated corpus. The build-time validation suite did not catch
  it; `min_release_rows` is 87,000, which 87,801 clears. A staleness guard on push and
  a row-count ratchet in validation are planned to prevent recurrence; neither is
  built yet.
- **Withdrawn:** 1.8.0 should not be treated as a usable release. It was live for
  roughly 14 hours, and the artefact still carrying that version string on R2 is the
  truncated build rather than what 1.8.0 was meant to denote, so anyone who pulled the
  dataset in that window holds a copy missing 694 rows with nothing in the version to
  indicate it. `snapshots/aps_gazette_vacancies-20260825.parquet` keeps it as a
  record; re-pull at 1.9.0.
- **Corrected:** rebuilt from the full corpus to 88,587 rows, checked against the
  21 August release (`snapshots/aps_gazette_vacancies-20260821.parquet`) as a strict
  superset on `vacancy_no` with zero losses, so every vacancy published on 21 August
  is present. The 92 additions are the 24, 25 and 26 August daily gazettes (45, 24 and
  23 notices) and nothing else.
- **Changed:** `description_clean` differs on 143 of the 88,495 rows common to both
  releases (0.16%). The changes span 2023-Q2 to 2026-Q3 rather than only recent
  quarters, and mostly restore text: 106 rows are longer, 37 shorter, median change
  +120 characters. Services Australia (60), the Federal Court (46) and Home Affairs
  (27) account for most of them. This is expected rather than a defect — boilerplate
  sentences qualify per quarterly bin but apply corpus-wide, so a sentence clearing
  the threshold in any one bin is stripped from that agency's ads in every year, and
  appending new ads can change stripping retroactively across the whole history. The
  method version is unchanged (`2026-07-v3`) and raw `description` is unaffected. See
  the data dictionary's `description_clean` method note.
- **Unchanged:** no other derived column moved. Across all 88,495 common rows,
  `job_family`, `job_family_confidence`, `posting_group_id`, `posting_kind`,
  `agency_canonical`, `classification_code` and `is_affirmative_measure` are identical
  to the 21 August release.

## 1.8.0 — 2026-08-26
- **Added:** `first_gazetted_date` — the earliest gazette issue on which a `vacancy_no`
  appeared, across daily and weekly gazettes, computed in `06_build_release.py` before
  deduplication. `gazette_date` records the issue the surviving row came from, which
  after dedup is the weekly rather than the daily the vacancy first ran in: **60,386 of
  87,801 rows (68.8%)** are dated later than the day the vacancy first appeared,
  by a median 3 days,
  and **99.6%** of `gazette_date` values fall on a Thursday. Weekday and daily-resolution
  series built on `gazette_date` therefore measure the deduplication, not agency
  behaviour, and weekly series misattribute the ~22% of rows first gazetted on a Friday
  to the following week. `gazette_date` is unchanged; no existing value moves.
- **Fixed (documentation):** the data dictionary's "closing_date before gazette_date"
  section explained the −1 to −3 day cases as gazette republication after a closing had
  passed. That was wrong — they are the deduplication shift. Measured against
  `first_gazetted_date`, 47 of the 76 negative rows are not negative at all; only 29 are
  genuine. Mean time-to-close was likewise understated at 13.60 days against a true 15.89.
  No data changed; the explanation did.

## 1.7.0 — 2026-07-14
- **Changed:** `description_clean` method `2026-07-v3`, fixing two signal-loss bugs.
  A fused inline section header (e.g. "About the Role We have a number of roles
  available…", no punctuation between header and sentence) previously caused the
  whole unit — header and the substantive sentence after it — to be dropped; only
  the header is dropped now. Separately, template sentences that also assert a
  substantive fact about the posting (e.g. "There are multiple vacancies
  available…", register/expression-of-interest/graduate-program/identified-position
  statements) are no longer stripped just because an agency standardised the
  wording. **26,867 of 87,315** described rows have a changed `description_clean`
  as a result; raw `description` is unaffected. See the data dictionary's
  `description_clean` method note for details.
- **Internal:** the boilerplate audit CSV's `half_year` column is renamed `quarter`
  (the binning was always quarterly; the old name and related prose were wrong),
  gained a `protected` column, and the pipeline now logs aggregate header-removal
  counts that were previously invisible.

## 1.6.0 — 2026-07-14
- **Added:** `posting_kind` — flags standing registers, entry-program intakes
  and bulk multi-position ads (~7% of rows at release time). Segmentation flag
  only; not a count correction — see the data dictionary. No existing column
  changed.

## 1.5.0 — 2026-07-07
- **Added:** `ps_act_employer` flag — boolean, True where the employing entity
  engages staff under the *Public Service Act 1999*, False for own-Act employers,
  Commonwealth companies and Parliamentary Service Act departments; null only where
  `agency_canonical` is null. Use it to filter APS-classification analysis — the
  own-Act employers with no APS classification (e.g. ACECQA, ANSTO, NHVR, the land
  councils) are ~100% null in `classification_code`.
- **Fixed:** the single 2020 Hearing Australia row now resolves to a canonical
  agency (was null); 2 single-row agency misattributions reattributed
  (VN-0704814 → Parliamentary Workplace Support Service; VN-0700097 → Independent
  Hospital Pricing Authority).
- **Internal:** a collision tripwire fails the build if `(gazette_id, vacancy_no)`
  ever stops identifying one vacancy; failed classification parses now retry;
  prompt-file integrity enforced by hash (`prompts/versions.json`); recently
  not-found gazette dates are re-probed for 28 days.

## 1.4.0 — 2026-07-07
- **Added:** `agency_lineage.csv` — machine-readable MoG predecessor/successor
  event table (renames, merges, splits; deliberately no split weights — see the
  data dictionary). Published beside the release; generated from the `MOG_CHANGES`
  table in `pipeline/04_build_crosswalk.py`.
- **Changed:** 75 pre-July-2022 rows (73 Australian Antarctic Division + 2
  Department of the Environment and Energy) move from Department of Climate Change,
  Energy, the Environment and Water / `"Climate and environment department"` to
  Department of Agriculture, Water and the Environment / `"Agriculture department"`,
  fixing an inconsistency where DCCEEW had a spurious pre-2022 trickle. Two
  published time series change: DCCEEW pre-2022-07 count is now 0; the Agriculture
  department group gains 75 rows in 2020–2022.
- **Changed:** the Infrastructure department canonical was renamed to its current
  official name, "Department of Infrastructure, Transport, Regional Development,
  Communications, Sport and the Arts" (sport transferred from the Health portfolio,
  effective 2025-05-13). All 1,379 rows across the three name eras (DITRDC →
  DITRDCA → DITRDCSA) relabel to this name; **no rows move**. The two earlier
  names remain as zero-row canonical members. A `DITRDCA → DITRDCSA` lineage row
  (rename) was added — the lineage table now has 14 rows. The chain is presented
  as one continuous series under the current name; see the data dictionary.

## 1.3.0 — 2026-07-07
- **Changed:** `description_clean` method v2 (`2026-07-v2`) adds a corpus-wide
  boilerplate pass. Fixes residual May-2025 gazette-template eligibility text that
  the per-agency method could not remove for small agencies (~3.5–5% of
  post-2025Q3 cleaned descriptions affected; now ≈0). The global pass also removes
  the long-standing RecruitAbility standard passage from small-agency ads across
  the whole 2020→present range, so some pre-2025 `description_clean` values change
  too. `description` (raw) is unchanged. Job-family classifications of
  already-classified rows are not re-run.

## 1.2.0: 2026-07-06
- **Added:** `is_affirmative_measure` and `posting_group_id`. Affirmative-measures
  variants of one posting (same agency, base title, classification, closing date)
  now share a linkage key; naive row counts overstate role counts by ~2.6% — see
  the data dictionary for counting guidance. No existing column changed.
  Measured on the 87,340-row release at implementation: 3,452 AM-flagged rows;
  4,775 rows linked into 2,895 posting groups (1,381 multi-row + 1,514 singleton
  AM groups); role keys (distinct `posting_group_id` else `vacancy_no`) = 85,460,
  i.e. 1,880 excess rows (2.2%).

## 1.1.2: 2026-07-06
- **Fixed:** interrupted parse runs could mark PDFs as parsed without persisting
  their records; parse log and raw parquet now flush together (every 100 PDFs and
  at end of run). Failed/missing PDFs are now retried on subsequent runs.
  Backfilled the two PS25 daily gazettes of 2026-06-22/23 that were skipped by the
  old logic — 1 new notice recovered (VN-0770373, National Health Funding Body,
  "Assistant Director, People", daily 2026-06-22); the other 49 vacancy numbers were
  already present via the 2026-06-25 weekly. Release rows 87,191 → 87,192.

## 1.1.1: 2026-07-06
- **Fixed:** AIFS misattribution. Notices printed under the
  "Services Australia (part of the Social Services Portfolio)" gazette header with the
  Australian Institute of Family Studies named in the division field were attributed to
  Services Australia. 116 rows (2020→2026) moved from Services Australia (1,498 → 1,382)
  to AIFS (2 → 118). Releases downloaded before 2026-07-06 carry the misattribution.
  (commit 7964b52)

## 1.1.0: 2026-06
- **Added:** `job_family`, `job_family_confidence`, `job_family_secondary` columns —
  LLM classification (claude-sonnet-4-6, prompt 2025-v2) against the APSC 2025 Job
  Family Framework. This is the initial job-family classification; no earlier
  job-family data was ever published.

## 1.0.0: baseline
- Early schema: 27 columns, no job-family classification.
