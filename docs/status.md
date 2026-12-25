# Status and handover

Date: 2026-12-26. Update this file at the end of each maintenance session. The rules on the
production architecture are in `CLAUDE.md`.

## Current state, 2026-12-26

**Version 1.11.0 is public.** Run 51666037740 published candidate `51548453632-1` on 2026-12-24 21:02 UTC.

- The public parquet, CSV and `.meta.json` have the same SHA-256 as the candidate. Parquet: `071f67cf6f03...`.
- 91,576 notices to 2026-12-17. Unresolved: 23 and 24 December, also in the metadata.
- The new dated copy is `snapshots/aps_gazette_vacancies-20261224.*`. It needs no correction.
- The workflow is enabled and `GAZETTE_SCHEDULE` is `on` since 2026-12-26, approved by the maintainer. The first
  weekly run is due on Friday 2027-01-01 (step 10). Scheduled runs start up to 12 hours after 01:00 UTC.
- **The 22 older dated copies are corrected**, approved by the maintainer on 2026-12-26. Runs 51842730759 and
  51843495102 published the `-r1` copies. Runs 51853405354 and 51853532132 deleted the public originals.
  The originals are in private R2 under `withdrawn/public-snapshots/`. Do not delete them. A separate comparison found equal
  rows and equal non-text columns in all 22. Details: `docs/proposal-snapshot-correction.md`.
- **Next:** watch the weekly run of 2027-01-01.

## Production state before the recovery

Read on 2026-12-24 from the GitHub Actions API, the run logs and the R2 inventory.

| Item | Value |
|------|-------|
| Workflow | `disabled_inactivity`: GitHub disabled it because the public repository had no activity. The last push was 2026-08-26 UTC |
| Last run | 41016707788, 2026-10-30 06:53 to 07:11 UTC, success. No run was started or failed after it |
| Last acquisition | 2026-10-30 06:54 UTC: 7 PDFs, issues of 26 to 30 October |
| Last processing | 2026-10-30 06:54 UTC: 6 PDFs, 401 notices. 177,016 raw rows in total |
| Last release built | 2026-10-30 07:09 UTC: 1.10.0, 90,385 notices, sha256 `bdde102bae3e...` |
| Last publication | 2026-10-30 07:11 UTC. The public file and its dated snapshot are the same |
| PDFs in R2 | 2,208, latest issue 2026-10-30. **R2 has no issue of November or December** |
| Consistency | Every manifest PDF is in R2. Hash ledger and archive agree by name and size. All 2,037 issues that need parsing are parsed, with equal counts |

Four PDFs in R2 (6 to 9 January 2025, named PS2) are not in the manifest. They are second copies
of the PS1 files of those dates, with the same vacancy numbers. All are in the release. No action.

The local folder is an exact older copy of 26 August: every local row of the manifest, parse
log and ledger is in R2, no hash differs, and R2 has 65 more PDFs. Local files are not
authoritative. The local 1.11.0 candidate in `data/release/candidates/` is a test output. Do
not publish it.

## Behaviour of the 1.11.0 code in the production workflow

| Correction | In a normal weekly run | Needs a full reparse |
|------------|------------------------|----------------------|
| Redaction in every text column | All rows | No |
| Salary | All rows | No |
| Lost descriptions (100 notices) | New issues only | Yes |

- Test of a normal weekly run with the new code, on held material in a scratch folder: raw rows
  from the old parser up to 14 August, then nine issues of 17 to 26 August as new. The result had
  the same 88,587 notices and `gazette_id` as the August release. All checks passed, check 11
  included. Step 08 in dry-run mode found no notice to classify.
- A full reparse of the PDFs held locally gave the same notices and the same `gazette_id` for
  each as the August release. Classifications are stored by `gazette_id` and `vacancy_no`, so a
  reparse repeats no paid API call.
- Publish 1.11.0 first from a run with the full reparse. Otherwise the same version number
  would cover two different sets of descriptions.

## Repairs, committed and in production

| Requirement | Where |
|-------------|-------|
| Missing issue, failed retrieval and incomplete file are kept apart. A failure is tried again on every run | `01_download.py` |
| Manifest is compared with the R2 archive before any request | `r2_sync.py reconcile` |
| PDFs, manifest, parsed rows and paid results are saved as each part ends | `r2_sync.py push-state`, workflow |
| One writer: workflow concurrency, a lock in R2, a check that no other writer changed the state, no writes from other computers | `r2_sync.py lock` and `push-state` |
| Batch ids, input hashes and results are stored. An open batch is collected, not submitted again | `08_classify_job_family.py` |
| Results are kept in a reparse, unless the description that the model reads doubles or halves, by at least 500 characters | `08_classify_job_family.py`, `plan` |
| Candidate and publication are separate runs. The stored file is the one published | workflow modes |
| Release check against the public release | `10_check_release.py`, bounds in `data/expectations.json` |
| Messages name the part that failed | `notify.py` |

A 403 answer means "absent" only if the host served another file in the same run. Otherwise it
is a failed retrieval and is tried again. If every date tried gives 403, the run stops only if a
weekly issue was due. The addresses requested, their order, the pauses and the User-Agent are as before.

Results on held material and on read-only R2 data, 2026-12-24:

- 69 offline tests pass. They include a stop during batch submission, a lost batch id, a stop in the
  middle of synchronous classification, two runs at the same moment and a stale local state.
- `reconcile` proposes no change to the production manifest and archive.
- The release check passes the 1.11.0 candidate as of 30 October. As of 24 December it withholds it,
  because seven weekly issues are absent.
- With the 1.11.0 text, no stored label changes and no notice of the August release needs a paid call.

## Recovery runs so far, 2026-12-24

Steps 1 to 9 of the sequence below are complete. The published candidate is `51548453632-1` (next section).

- **Run 51664551640** (`publish-candidate`, 2026-12-24 20:48 UTC): the release check passed, then the guard in
  `r2_sync.py publish` stopped the run before any public write. The guard compares the date of the last
  notice (17 December) with the date of the last PDF in R2 (22 December). The issues of 18, 21 and 22
  December are parsed and have no notice, so the dates differ although no issue is missing. Public files
  and dated copies are unchanged.
- **Guard corrected** (maintainer's decision, 2026-12-25): for each PDF dated after the last notice, the guard
  reads the PDF from R2 and counts its vacancy numbers. A number, or a PDF that cannot be read, stops the
  publication. It does not use the parse log, which a bad build can change. The row count check is as before.
- **Run 51666037740** (`publish-candidate`): succeeded. The guard found no vacancy number in the three issues.

- **Run 51523922808** (`full_reparse`): 51 PDFs, 27.1 MB, all seven missing weekly issues. All 2,081 PDFs
  were parsed again (179,458 rows). State is saved. It stopped at validation: `VN-0774458` has an agency
  that differs from its division. The pair is now on the approved list.
- **Run 51534314021**: stopped at the download. Only 23 and 24 December were left, and the host answered
  403 for them. The downloader stopped too strictly in that case. That is corrected.
- A test on scratch copies gives 91,576 notices, 1,191 new, none lost, and 1,191 paid classifications.
- **Run 51537829248**: succeeded. No PDF was downloaded and none parsed again. 1,191 notices were
  classified in one batch, with no error. The candidate has 91,576 notices, 1,191 new, none lost.

Requests to the APSC host, calculated from the code: about 365 HEAD and 51 GET in the three runs.

Coverage of the candidate:

- The last notice is of 17 December. The issues of 18, 21 and 22 December are held and have no notice.
- 23 and 24 December answered 403. They are unresolved, not confirmed absences, and are in
  `unresolved_gazette_dates`. Local manifests show gaps every Christmas, but on different dates.

## Second redaction correction, 2026-12-24

The maintainer did not approve candidate `51537829248-1`: the review found contact details in it. Keep
it unchanged in private R2 as provenance. **Do not publish it.** The replacement stays version 1.11.0.

- **Found:** 203 older notices (2020 to 2026) had a contact detail left in the text: 197 numbers and 21 names. Most are a
  number of eight digits without an area code after the officer's name. The others are numbers with a digit
  or bracket too few or too many. Most of the names are of a second officer after "or" or "and". All are in the
  public 1.10.0 too. No new notice had one.
- **Why the check passed:** validation check 11 looked for the same number formats as the redaction.
  It could only show that the redaction ran. Its pass on the first candidate was not evidence of completeness.
- **Corrected:** `redaction.py`, method `2026-12-v3`.
- **Independent check:** `contact_check.py`, validation check 12. It parses all groups of digits and reads
  the words around them. It shares no pattern or word list with `redaction.py`. It runs in step 07 and step 10,
  and a finding withholds the release. It reports 199 notices of the first candidate and none of the corrected text.
- **Full rebuild on scratch copies of the R2 state:** 91,576 notices. Only `description`, `description_clean`
  and `duties_text` differ from the first candidate. No notice needs a paid classification.

- **Limits of the independent check:** it was tuned with this same dataset, by the same author as the
  redaction. No finding is therefore strong evidence, not proof, and a new form of contact detail in a later
  issue can pass. It does not see numbers of fewer than eight digits, or a name without a redacted detail
  beside it. It can also report a number that is no contact. That withholds a release until a person looks.

**Corrected candidate `51548453632-1`** (run 51548453632, 2026-12-24, commit `e9770b9`, version 1.11.0):

- Parquet SHA-256 `071f67cf6f03e3ae414848fe04197942a4e83342e8a861f1d7e5dcd7db6936e4`.
- 91,576 notices to 17 December, 1,191 new, none lost. Unresolved: 23 and 24 December. All checks passed.
- Only the three text columns differ from the first candidate, in 205 notices. The first candidate and the saved
  state in R2 are unchanged. No request to the APSC host, no PDF parsed, no paid classification.

The mode `rebuild-candidate` made it from the saved state:

    gh workflow run update_dataset.yml --ref main -f mode=rebuild-candidate

It sends no request to an agency, parses no PDF, gets no Anthropic key and stops if a notice needs a
paid classification. It writes only the lock and the new candidate to private R2.
A `publish-candidate` run checks the stored file again, so check 12 would withhold the first candidate.

Do not use `full_reparse` again for the recovery: the parsed state is complete.

## Expected load of the recovery run

The acquisition arrangements are unchanged, and the code enforces no limit on requests or volume.
Expected for 2 November to 24 December: about 315 HEAD and 55 GET, about 28 MB, one at a time. About 40
HEAD more for each further week. Expected classifications: 1,300 to 2,100 notices, by batch.

## Recovery sequence

Each step needs the maintainer's approval. The maintainer runs the Git and `gh` commands,
unless they say otherwise. The time relative to Friday does not matter, because of the gate.

1. Commit and push. The workflow is disabled, so nothing starts.
2. `gh variable list`. `GAZETTE_SCHEDULE` must be absent or `off`.
3. `gh workflow enable update_dataset.yml`. Scheduled runs now appear as skipped.
4. `gh workflow run update_dataset.yml -f mode=candidate -f full_reparse=true`
5. If the run stops, or the check says that notices are not classified yet, run it again. Leave out
   `full_reparse` if the step "Save state" succeeded:
   `gh workflow run update_dataset.yml -f mode=candidate`. Repeat until the check passes.
6. Review the candidate, read-only: `r2_sync.py status` for its id, then the run summary. Expected:
   version 1.11.0, 90,385 notices plus the new ones, none lost, no empty description, about 5,000
   changed descriptions, 410 changed `salary_max`. A Thursday without a weekly issue needs a check
   at APSC's site by a person before it goes in `known_absent_weekly`.
7. `gh workflow run update_dataset.yml -f mode=publish-candidate -f candidate_id=<id>`
8. Compare the public `.meta.json` with the candidate's.
9. `gh variable set GAZETTE_SCHEDULE --body on`. Weekly releases are then automatic again.
10. Watch the next Friday run. Then take up the deferred work.

If a run crashes and leaves the lock, it expires after 6 hours. To go back, the state of 30 October
is in private R2 under `snapshots/*-20261030.*`. The public release changes only in step 7.

## Deferred

- **Access policy of the downloader** (maintainer, 2026-12-24): reading `robots.txt`, stopping at a
  refusal, `Retry-After`, limits on requests and file size, a record of each response. Not a condition for the
  recovery. No `robots.txt` request was sent.
- **foiserver** starts and monitors the workflow: `docs/proposal-foiserver-trigger.md`.
- **98 notices** were classified when their description was lost or cut. The recovery keeps those labels.
  Classifying them again would cost 98 calls.
- **`salary_basis`** column for 42 rows with hourly or daily rates.
- **Agency names:** the crosswalk to the organisations register exists since 2026-12-26: `docs/agor-crosswalk.md`. It is
  interim, until the planned shared table of agency identities replaces it. Three names (772 notices) stay unresolved for the shared table.
- **Old repository:** `aps-gazette` has code that writes PDFs to R2 with its own credentials. Remove its
  credentials if nobody uses it.

## Decisions on record, 2026-12-24

No local acquisition or processing for production. No weekly approval by a person. Offline repairs
approved. `robots.txt` request and access-policy changes withdrawn. foiserver agreed
in principle, not to be started yet. Snapshot correction: approved and done on 2026-12-26.

## Findings that need no change

- `VN-0699046` first appeared on 2021-12-15 and has a weekly row of 2022-01-06. Both are correct.
- `VN-0752313` has mixed fields because of its source layout. It is now redacted.

## Prompt for the next session

> Work in aps-gazette-public. Read CLAUDE.md and docs/status.md. Run `git log -3` and
> `r2_sync.py status` to see how far the "Recovery sequence" is. I approve these steps: [numbers].
> Do only those, in order, and report after each run. Do not write to R2 from this computer, request
> gazettes, change the schedule variable or publish without my approval of that step. Do not print
> contact details. Do not commit.
