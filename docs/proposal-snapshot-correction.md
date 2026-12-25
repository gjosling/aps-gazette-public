# Proposal: correct the public snapshots

Status: proposal of 2026-12-24. Approved by the maintainer and completed on 2026-12-26
(UTC 2026-12-25). All 22 copies are corrected and the public originals are deleted. The text below is the plan as it was
carried out. The runs are in `docs/status.md`.

## Problem

The public bucket has 22 dated snapshots, from 2026-07-06 to 2026-10-30 (versions 1.3.0 to
1.10.0, about 400 MB each). Each comes from the old redaction method. In the two that were tested
on held copies (17 July and 26 August), the new method changes about 4,900 descriptions each. The files
are not linked from the documentation, but anyone who knows the name pattern can download them (checked
2026-12-26). The latest public file and the copy of 2026-12-24 are 1.11.0 and are not affected.

## Release identity and checksums

A corrected file has different bytes, so it needs its own name and SHA-256. Do not put new
bytes under an old name: someone who cites the old checksum would then see a silent change.

| Item | Proposal |
|------|----------|
| Corrected file | `snapshots/aps_gazette_vacancies-YYYYMMDD-r1.parquet` with its own `.meta.json` |
| `dataset_version`, `build_timestamp_utc`, `git_sha`, `row_count` | Unchanged: the same release |
| New keys | `redaction_revision` = 1, `redaction_method_version`, `corrected_at_utc`, `original_sha256` |
| Old parquet | Moved to the private bucket, then removed from the public one |
| Old `.meta.json` | Stays, with `status` = `withdrawn`, the reason and the name of the corrected file |

The old `.meta.json` must keep `row_count`, because the publication guard in `r2_sync.py` reads
it. The guard ignores the `-r1` files. The tests cover both.

## Method

`pipeline/correct_snapshots.py` applies `redaction.redact_frame` to the text columns of each copy.
Nothing else changes: no salary or parser correction, no new row. Limits: text that the old method removed
by mistake stays removed, and the known limits of the new method apply.

Checks for each file, as written: same columns, types, rows and order. Every column except the text columns is equal.
Each changed value has a redaction mark or is empty. Checks 11 and 12 find nothing. A second redaction
changes nothing. A copy that fails a check is not published, and the others continue.

Check 12 has one reviewed exception, `VN-0717728`: a list of position numbers that the old redaction damaged.
The exception covers that text of that notice only.

## Preservation of originals

The script copies each original parquet and `.meta.json` to `withdrawn/public-snapshots/` in the private
bucket and reads the parquet back. It deletes the public original only if the private copy and the public corrected
copy, both read back again, have the expected SHA-256.

## Downstream consumers

- Mudlark's pilot used the build of 2026-10-16 (sha256 `3a5a9295da6c...`). It can keep that
  hash as provenance. It should import 1.11.0, not `-r1`, and record the change as a dataset
  correction.
- Other users are unknown. State the withdrawal in the public changelog, without examples.
- Copies already downloaded cannot be recalled. The site did not serve these files from a cache
  on 2026-12-26 (`cf-cache-status: DYNAMIC`). Check an old address after the removal.
- The CSV has no dated copies, so only the latest file is affected.

## Procedure

The workflow `correct_snapshots.yml` is manual only and uses the production lock. Allow 5 hours for all copies
(5 minutes each on the maintainer's computer), so do not start it on a Friday. It can be repeated: it
continues with what is not done. `-f date=YYYYMMDD` limits it to one copy.

1. `gh workflow run correct_snapshots.yml -f mode=publish -f date=20260706`. Review this one corrected copy.
2. `gh workflow run correct_snapshots.yml -f mode=publish`. It saves the originals privately, publishes the corrected
   copies and removes nothing. `mode=check` does the same tests and writes nothing.
3. Review the summary: 22 copies published, no copy stopped.
4. `gh workflow run correct_snapshots.yml -f mode=withdraw`. **It deletes the 22 public originals.** If R2
   refuses the deletion, the public credentials do not allow it. Nothing is lost, and the run can be repeated.
5. Check the old addresses. Then update `CHANGELOG.md`, `release-contract.md` and `status.md`.
