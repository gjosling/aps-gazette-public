# The two PDF hash files

**Date:** 2026-08-27 · **Status:** current

The repo holds two files of source-PDF SHA-256 hashes. They look interchangeable and
are not. Confusing them would either freeze the live ledger (breaking
`gazette_pdf_sha256` coverage as the archive grows) or overwrite the baseline
(destroying the only pinned record of what the archive looked like at a moment).

| | `data/pdf_sha256.csv` | `data/pdf_hashes.csv` |
|---|---|---|
| Role | **Frozen** integrity baseline | **Live** pipeline state |
| Pinned to | 2026-08-26 | nothing — tracks current state |
| Written by | nobody; hand-produced, committed | `r2_sync.py push-pdfs` / `hash-pdfs` |
| Git | committed | gitignored, like `manifest.csv` |
| Storage | the repo | private R2, pulled and pushed each run |
| Columns | `filename, sha256, bytes, r2_status, r2_sha256` | `filename, sha256, bytes` |
| Feeds | nothing; audit only | the `gazette_pdf_sha256` release column |

## Why the baseline stays frozen

Its value is that it does **not** track current state. It is a committed, reviewed
record of what 2,092 local PDFs hashed to on 2026-08-26, with each file's R2
verification status at that moment. Drift between it and live state is the signal, not
a defect — it is what lets a later question ("did this PDF change?") be answered
against something that cannot itself have been rewritten by the process under
suspicion. Making it CI-maintained would destroy exactly that property.

It is therefore never written by the pipeline. It goes stale by design: as at
2026-08-27 it covers 2,092 of 2,143 archived PDFs, its 247 `absent_from_r2` rows have
since been archived, and 51 later downloads are absent from it. All of that is expected.

## Why the ledger has to exist separately

CI discards `data/pdfs/` when the runner exits, so a build-time hash of the local PDF
directory would cover only the handful of PDFs that run downloaded — a few of the ~560
PDFs behind the release, null for the rest. The ledger is pipeline state in the same
class as `manifest.csv` and `parse_log.csv`: pulled at the start of a run, updated when
PDFs are archived, pushed and snapshotted at the end.

It is merged, never rewritten — a run sees only its own new downloads and unions them
onto the pulled ledger. A rewrite would truncate it to one morning's work. `push` also
refuses a local ledger with fewer rows than the remote, or one missing a filename the
remote holds (`--force-stale` overrides, as with the publish guard).

## If you are re-running tier-1 verification

Use the baseline, not the ledger: re-fetch from APSC and compare against
`pdf_sha256.csv`. Comparing a freshly pulled archive against the ledger mostly proves
R2 agrees with itself. See the verification-tier counts in the CHANGELOG entry for the
release you care about.

Related: [`provenance-scope.md`](provenance-scope.md) (the agreed scope), and
`pipeline/pdf_ledger.py` (the ledger implementation).
