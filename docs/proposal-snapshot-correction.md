# Proposal: correct the public snapshots

Status: proposal of 2026-12-24. Not approved. No file is changed.

## Problem

The public bucket has 22 dated snapshots, from 2026-07-06 to 2026-10-30 (versions 1.3.0 to
1.10.0, about 400 MB each). Each comes from the old redaction method. The three releases that
were checked have contact details that it missed, in about 4,700 descriptions each. The latest
public file has the same fault until 1.11.0 is published.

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
it. The guard must also ignore or accept the `-r1` files. Test both first.

## Method

Apply `redaction.redact_frame` to the text columns of each snapshot. Change nothing else: no
salary or parser correction, no new row. Limits: text that the old method removed by mistake
stays removed, and the known limits of the new method apply.

Checks for each file: same rows, order, identifiers and columns. Only text columns differ. Check
11 finds nothing. A second pass changes nothing.

## Preservation of originals

1. Copy each original to `withdrawn/public-snapshots/` in the private bucket.
2. Read the copy back and compare its SHA-256 with the `.meta.json`.
3. Remove the public original only after that. Keep a list of names, sizes and hashes in private R2.

## Downstream consumers

- Mudlark's pilot used the build of 2026-10-16 (sha256 `3a5a9295da6c...`). It can keep that
  hash as provenance. It should import 1.11.0, not `-r1`, and record the change as a dataset
  correction.
- Other users are unknown. State the withdrawal in the public changelog, without examples.
- Copies already downloaded cannot be recalled. Copies in the cache of `data.foiforest.org` need
  a purge.
- The CSV has no dated copies, so only the latest file is affected.

## Where it runs, and order

One manual run in GitHub Actions, one snapshot at a time, with a first run that writes nothing.
Do it after 1.11.0 is public. It is not part of the recovery. It needs approval, because it removes public files and
`r2_sync.py` otherwise deletes nothing.

If the delay is not acceptable, the 22 originals can first be moved to the private bucket.
Then dated links fail until the corrected files exist.
