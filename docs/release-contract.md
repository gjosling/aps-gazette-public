# Release contract

What a consumer of the APS Gazette vacancy dataset can rely on. It describes the published
files, not the working files under `data/`. Column definitions, redaction and normalisation:
[data_dictionary.md](data_dictionary.md). Corrections: [CHANGELOG.md](CHANGELOG.md).

## Where a release is

| File | Address | Changes |
|------|---------|---------|
| Latest release | `https://data.foiforest.org/gazette/aps_gazette_vacancies.parquet`, `.csv.gz`, `.meta.json` | Replaced by each build |
| Dated copy | R2 key `snapshots/aps_gazette_vacancies-YYYYMMDD.parquet` and `.meta.json` in the public bucket | Fixed after its UTC day ends |
| Corrected copy | `snapshots/aps_gazette_vacancies-YYYYMMDD-r1.parquet` and `.meta.json`, for the 22 copies of 2026-07-06 to 2026-10-30 | Fixed |

A new release appears only after automated checks pass. If they fail, the last one stays.
The dated copy is the one to import and cite. The date is the UTC build day.

The original parquets of those 22 copies were withdrawn on 2026-12-26, because they had contact
details in the text. Their `.meta.json` files stay, with `status` = `withdrawn` and `replaced_by`. The
`.meta.json` of a corrected copy has `redaction_revision` and `original_sha256`. It has the same
rows and identifiers as the original, and only text columns differ.

## What identifies a release

The parquet has these values under `aps_gazette:*` metadata keys. The `.meta.json` file has the
same values, and the size and SHA-256 of each file.

| Key | Use |
|-----|-----|
| `dataset_version` | Meaning of the values. A MINOR change can alter old rows |
| `schema_version` | Column names, order and types. Stop if it is not one you know. From 1.11.0 |
| `build_timestamp_utc` | Order of builds. Weekly builds keep the same `dataset_version` |
| `git_sha` | Code that made the build |
| `corpus_min_gazette_date`, `corpus_max_gazette_date`, `row_count` | Coverage. The minimum is from 1.11.0 |
| `unresolved_gazette_dates` | Dates with a failed retrieval, separated by commas. An issue may exist. Empty if there are none. From 1.11.0 |
| `redaction_method_version`, `boilerplate_method_version`, `job_family_prompt_version` | Methods |
| `pipeline_stage` | `08_classify_job_family` for a complete build. Do not import any other |

Each row names its source PDF in `gazette_pdf_url` and `gazette_pdf_sha256`.

## Identity of a notice

- `vacancy_no` is unique within a release. The build does not guarantee it across years.
- For a stable identifier, use `vacancy_no` with the year of `first_gazetted_date`. The parts
  come from the first issue and do not change when a weekly row replaces a daily row.
- No notice disappeared between the July and 30 October 2026 releases.
- `gazette_date`, `gazette_type`, the source PDF and the printed fields can change once, when
  the weekly row replaces the daily row. That is not an amendment by the agency.

## How to import a new release

1. Read `.meta.json`. If its parquet SHA-256 is already imported, stop.
2. Check `schema_version` and `pipeline_stage`.
3. Download the parquet and compare its SHA-256 with `.meta.json`. The files are uploaded one
   after another, so a mismatch can mean that a publication is in progress. Try again later.
4. Compare `row_count` with the last import. A lower number is a fault: ask the maintainer.
5. Store the file with its hash and import it. Compare rows by the identifier above.
