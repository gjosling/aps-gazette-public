# Join agencies to the organisations register

`data/agency_agor_crosswalk.csv` links names in `agency_canonical` to the Australian Government
Organisations Register (AGOR). It is a separate reference file. The published dataset, its schema and
its version do not change, and `agency_canonical` keeps its values. The mappings are interim, for analysis.

It covers only the 22 names that an exact comparison with the register titles cannot resolve. The other
144 names each match one register identifier by title. A shared table of agency
identities for several projects is planned and will replace it. Do not build a second list from it.

## Coverage

Measured on 2026-12-26 with version 1.11.0 (91,576 notices, 166 names) and the 34 AGOR snapshots that have
identifiers (2018-07-01 to 2026-09-30).

| Result (`agor_match`) | Names | Notices | Share |
|---|---|---|---|
| `register_title`: the title matches one identifier | 144 | 87,220 | 95.24% |
| `mapped`: identifier from the crosswalk | 17 | 3,346 | 3.65% |
| `unresolved`: not decided | 3 | 772 | 0.84% |
| `related_only`: Federal Circuit and Family Court of Australia | 1 | 143 | 0.16% |
| `outside_agor`: High Court of Australia | 1 | 94 | 0.10% |
| No `agency_canonical` | 0 | 1 | 0.00% |

With an identifier: 90,566 notices, 98.90%. Without the crosswalk: 95.24%. Of these, 89,940 notices have a body
that is still in the latest snapshot. The other 626 belong to bodies that ended, so the second join below finds no row for them.

## How to join

Join on `agor_id`, never on the title. Some register titles belong to two identifiers, so a join on
the title duplicates the notices of these agencies: 803 extra rows with the latest snapshot.

```python
import sys
import pandas as pd
sys.path.insert(0, "pipeline")
import agor_crosswalk

notices = pd.read_parquet("aps_gazette_vacancies.parquet")
register = pd.read_parquet("agor.parquet")    # columns snapshot_date, title, agor_id
notices = agor_crosswalk.join(notices, register)   # keeps every notice once

latest = register[register["snapshot_date"] == register["snapshot_date"].max()]
notices = notices.merge(latest, on="agor_id", how="left", validate="many_to_one")
```

`join` needs `agency_canonical` and `first_gazetted_date`. It adds three columns to your copy of the data:

- `agor_id`: the identifier, or empty.
- `agor_match`: how it was found, as in the table above.
- `before_agor_id`: True if the notice is older than the first AGOR snapshot with its identifier.

If `before_agor_id` is True, use `agor_id` only to add up notices under the current organisation. **It is not the register
entry at the date of the notice.** This is so for 314 notices of nine agencies, and 267 of them are of the Fair Work Ombudsman. The other
names are mostly new agencies that advertised before the next quarterly snapshot.

The register table comes from the dated CSV files on data.gov.au (`Id` is `agor_id`, `Title` is `title`). Put
the date of each file in `snapshot_date` and join the files. With only the latest file, former names do not match.

To check the crosswalk against a new register or release:

    .venv/bin/python pipeline/agor_crosswalk.py REGISTER.parquet RELEASE.parquet

## Columns

| Column | Meaning |
|---|---|
| `agency_canonical` | Name in the dataset. One row per name |
| `mapping_status` | `mapped`, `related_only`, `outside_agor` or `unresolved` |
| `agor_id`, `agor_title` | Identifier, and its title on the reference date. Only for `mapped` |
| `match_basis` | `other_title_of_same_body`. `employing_entity_of_two_with_same_title`: the entity has the staff and the other entry is its office holders. `office_of_listed_office_holder`: the register has only the office holder |
| `agor_id_first_snapshot` | First AGOR snapshot with this identifier. Identifiers start on 2018-07-01 |
| `agor_id_use` | `any_notice_date`, or `current_identity_only` if the dataset has notices older than the identifier |
| `related_agor_ids`, `relationship` | Other entries, separated by semicolons. Information only: do not assign notices to them |
| `related_agor_id_periods` | First and last AGOR snapshot of each related entry |
| `agor_reference_date` | Date of the AGOR snapshot used |
| `reviewed_on`, `review` | Date and state of the review by the maintainer |
| `provenance`, `note` | Source file with its SHA-256, and the reason for the row |

## Cases that need care

- **Federal Circuit and Family Court of Australia** stays one entity. The register lists Division 1 and
  Division 2 only. The notices have no `agor_id`, and nothing assigns them to a division.
- **High Court of Australia** is a valid entity without a register entry.
- **Fair Work Ombudsman** has two identifiers over time, with the same ABN:
  - Current: `O-007950`, in the snapshots from 2023-04-01.
  - Earlier: `O-000837`, in the snapshots to 2023-01-01. It also covered the Registered Organisations Commission.

  The crosswalk gives the current identifier, so that all 416 notices add up under the current organisation. For the 267 notices
  before 2023-04-01 it is not historically accurate, and `before_agor_id` is True. The snapshots do not show the exact
  day of the change between 2023-01-01 and 2023-04-01, so the identifier of 24 of these notices is uncertain.
- **Parliamentary Workplace Support Service:** 11 notices are from before the first snapshot of its entry (2023-12-31), so its identifier is for the current organisation only.
- **eSafety:** the register lists the Commissioner, under the Australian Communications and Media Authority, not the office.
- **Australian Human Rights Commission, Fair Work Commission and Safe Work Australia** each have two entries with the same title:
  the entity and its office holders. The crosswalk uses the entity. The register marks it as a Statutory Agency under the
  Public Service Act, so it employs the staff, and names it as the parent of the other entry.
- **Three names stay unresolved.** The Australian Energy Regulator changed its entries: the entity is only in the snapshot of 2026-09-30.
  The Australian Children's Education and Care Quality Authority has two entries that follow each other. The Therapeutic Goods
  Administration has no entry with an identifier.
- **Renamed departments** keep one identifier in the register. A join to the latest snapshot therefore shows the
  current title for older notices. For example, notices of the Department of Agriculture, Water and the Environment show the Department of
  Agriculture, Fisheries and Forestry. Use `agency_canonical` for the name at the time of the notice.
- The publisher says that the identifier is not a long-life key. Run the check above for each new snapshot.
