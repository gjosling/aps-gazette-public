# APS Gazette dataset

This repository is the authoritative source of the APS Gazette vacancy dataset. The older
`aps-gazette` repository is superseded: do not run its pipeline, workflows or R2 scripts.

Read `docs/status.md` first for the current state and open decisions. Then, as needed:
`README.md` (pipeline), `docs/data_dictionary.md` (columns, limits), `docs/release-contract.md`
(what consumers rely on), `docs/CHANGELOG.md` (corrections).

## Production architecture (maintainer's decision, 2026-12-24)

- Production is the GitHub Actions workflow `update_dataset.yml` with its state in private R2.
  It alone acquires gazettes, builds releases and publishes them.
- R2 is authoritative: `manifest.csv`, `parse_log.csv`, `pdf_hashes.csv`,
  `gazette_vacancies_raw.parquet`, `job_family_classifications.parquet` and `pdfs/`. Files in
  the local `data/` folder are old copies and prove nothing about production.
- Do not download gazettes to this computer, process them in a parallel local workflow, or
  build or publish a dataset from local files. This caused the 1.8.0 loss of 694 rows.
- Local work is for tests on material already held. Write the output to a scratch folder.
- If acquisition is needed, it runs through the workflow and uses the PDFs already in R2 first.
- Weekly publication needs no approval by a person. Automated checks withhold a bad release.
  Recovery runs, and changes of schema or policy, need the maintainer's approval.

## Rules specific to this project

- `r2_sync.py` refuses to write to R2 outside GitHub Actions. Do not work around that. Never use
  `--force-stale` without an explicit decision.
- The workflow runs the code on `main`. A Git push of pipeline code therefore reaches the
  public at the next weekly run, if the workflow is enabled and `GAZETTE_SCHEDULE` is `on`.
- A parser change reaches old rows only through a run with `full_reparse`.
- `contact_check.py` must stay independent of `redaction.py`: no shared pattern, word list or import.
  A correction from the redaction to a later step needs only a run with `rebuild-candidate`.
- A classification is paid for. Do not remove `job_family_batches.json` or the input hashes.
- Access-policy changes to `01_download.py` (robots.txt, refusal rules, request and size limits) are
  deferred by the maintainer (2026-12-24). Do not add them without a new decision.
- Do not infer publication history from local files. Ask the maintainer.
- `data/release/` between steps 06 and 07 holds text that is not redacted.
- Raw parquets, PDFs and `data/diagnostics/` hold contact details. Do not print rows from them.
  Mask every field in audit output. Test fixtures are invented.
- `vacancy_no` and `first_gazetted_date` are the identity that Mudlark uses. Do not change them.
- Bounds in `data/expectations.json` are the maintainer's decisions.

## Commands

    .venv/bin/python -m unittest discover -s tests     # under a second
    .venv/bin/python pipeline/r2_sync.py status        # production state, read-only
    .venv/bin/python pipeline/validation.py --raw      # parse log against raw parquet

A change to published values needs a new `DATASET_VERSION` in `pipeline/release_io.py` and a
changelog entry. A change to the columns also needs a new `SCHEMA_VERSION`. A change to the
redaction needs a new `REDACTION_METHOD_VERSION`.
