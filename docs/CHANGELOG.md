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
