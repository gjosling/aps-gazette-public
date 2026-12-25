#!/usr/bin/env python3
"""
agor_crosswalk.py — Join agency_canonical to the Australian Government Organisations Register (AGOR).

Not part of the build: the workflow does not run it, and the release does not have its columns.
docs/agor-crosswalk.md explains the file data/agency_agor_crosswalk.csv and its limits.

    .venv/bin/python pipeline/agor_crosswalk.py REGISTER.parquet RELEASE.parquet

REGISTER has one row per body and AGOR snapshot, with the columns snapshot_date, title and
agor_id. The command checks the crosswalk against both files and reports the coverage. It
writes nothing.
"""

import re
import sys
from pathlib import Path

import pandas as pd

CROSSWALK = Path(__file__).resolve().parent.parent / "data" / "agency_agor_crosswalk.csv"
STATUSES = {"mapped", "related_only", "outside_agor", "unresolved"}
USES = {"any_notice_date", "current_identity_only"}


def title_key(name: str) -> str:
    """Compare names without case, punctuation or a leading "The"."""
    name = re.sub(r"['\u2019]", "", name.lower())
    return re.sub(r"^the ", "", re.sub(r"[^a-z0-9]+", " ", name).strip())


def load(path=CROSSWALK) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def _with_id(register: pd.DataFrame) -> pd.DataFrame:
    r = register[register["agor_id"].notna() & register["title"].notna()].copy()
    r["snapshot_date"] = r["snapshot_date"].astype(str).str[:10]
    return r


def problems(crosswalk: pd.DataFrame, register: pd.DataFrame | None = None) -> list:
    """An empty list means that the crosswalk is safe to join. The register is optional."""
    found = []
    if not crosswalk["agency_canonical"].is_unique:
        found.append("a name has more than one row, so a join would duplicate notices")
    if set(crosswalk["mapping_status"]) - STATUSES:
        found.append("unknown mapping_status")
    mapped = crosswalk["mapping_status"] == "mapped"
    if ((crosswalk["agor_id"] != "") != mapped).any():
        found.append("agor_id must be present for mapped rows and for no other row")
    if not crosswalk.loc[mapped, "agor_id"].is_unique:
        found.append("two names have the same agor_id")
    if (crosswalk["agor_id_use"].isin(USES) != mapped).any():
        found.append("agor_id_use must be present for mapped rows and for no other row")
    if register is None:
        return found
    r = _with_id(register)
    span = r.groupby("agor_id")["snapshot_date"].agg(["min", "max"])
    for row in crosswalk.itertuples():
        related = [i for i in row.related_agor_ids.split(";") if i]
        if row.agor_id in related:
            found.append(f"{row.agency_canonical}: agor_id is also a related identifier")
        if set(related) - set(span.index):
            found.append(f"{row.agency_canonical}: a related identifier is not in the register")
        elif row.related_agor_id_periods != ";".join(f"{i} {span.at[i, 'min']}/{span.at[i, 'max']}" for i in related):
            found.append(f"{row.agency_canonical}: related_agor_id_periods differs from the register")
        if row.mapping_status != "mapped":
            continue
        entry = r[r["agor_id"] == row.agor_id]
        now = entry[entry["snapshot_date"] == row.agor_reference_date]
        if len(now) != 1 or now["title"].iloc[0] != row.agor_title:
            found.append(f"{row.agency_canonical}: {row.agor_id} does not have this title on the reference date")
        elif entry["snapshot_date"].min() != row.agor_id_first_snapshot:
            found.append(f"{row.agency_canonical}: agor_id_first_snapshot differs from the register")
    return found


def resolve(names, register: pd.DataFrame, crosswalk: pd.DataFrame) -> pd.DataFrame:
    """One row per name: agency_canonical, agor_id, agor_match. The crosswalk has priority over titles.

    A title counts only if it belongs to exactly one agor_id in all snapshots that have ids.
    """
    r = _with_id(register)
    by_title = r.assign(key=[title_key(t) for t in r["title"]]).groupby("key")["agor_id"].agg(lambda x: sorted(set(x)))
    listed = crosswalk.set_index("agency_canonical")
    rows = []
    for name in sorted(set(names)):
        if name in listed.index:
            rows.append((name, listed.at[name, "agor_id"] or None, listed.at[name, "mapping_status"]))
            continue
        ids = by_title.get(title_key(name), [])
        rows.append((name, ids[0] if len(ids) == 1 else None,
                     {0: "not_in_register", 1: "register_title"}.get(len(ids), "ambiguous_title")))
    return pd.DataFrame(rows, columns=["agency_canonical", "agor_id", "agor_match"])


def join(notices: pd.DataFrame, register: pd.DataFrame, crosswalk: pd.DataFrame | None = None) -> pd.DataFrame:
    """Add agor_id, agor_match and before_agor_id. Every notice stays once, in the same order.

    before_agor_id is True if the notice is older than the first AGOR snapshot with its agor_id.
    The identifier then shows the current organisation, not the register entry of that date.
    """
    crosswalk = load() if crosswalk is None else crosswalk
    table = resolve(notices["agency_canonical"].dropna(), register, crosswalk)
    out = notices.merge(table, on="agency_canonical", how="left", validate="many_to_one")
    out.index = notices.index
    first = out["agor_id"].map(_with_id(register).groupby("agor_id")["snapshot_date"].min())
    out["before_agor_id"] = out["first_gazetted_date"].astype(str).str[:10] < first.fillna("")
    return out


def main(register_path: str, release_path: str) -> int:
    crosswalk = load()
    register = pd.read_parquet(register_path, columns=["snapshot_date", "title", "agor_id"])
    notices = pd.read_parquet(release_path, columns=["vacancy_no", "agency_canonical", "first_gazetted_date"])
    bad = problems(crosswalk, register)
    out = join(notices, register, crosswalk)
    if not out[notices.columns.tolist()].equals(notices):
        bad.append("the join changed, removed or duplicated notices")
    absent = set(crosswalk["agency_canonical"]) - set(notices["agency_canonical"].dropna())
    if absent:
        bad.append(f"names that the release does not have: {sorted(absent)}")
    shared = set(crosswalk["agor_id"]) & set(out.loc[out["agor_match"] == "register_title", "agor_id"])
    if shared:
        bad.append(f"agor_id used by the crosswalk and by another name: {sorted(shared)}")

    r = _with_id(register)
    exact = r.groupby("title")["agor_id"].nunique()
    before = notices["agency_canonical"].map(exact).eq(1).sum()
    n = len(notices)
    print(f"{n:,} notices, {notices['agency_canonical'].nunique()} names")
    print(f"exact title with one agor_id, no crosswalk: {before:,} ({before / n:.2%})")
    out["agor_match"] = out["agor_match"].fillna("no agency_canonical")
    table = out.groupby("agor_match").agg(names=("agency_canonical", "nunique"), notices=("vacancy_no", "size"))
    table["share"] = (table["notices"] / n).map("{:.2%}".format)
    print(table.sort_values("notices", ascending=False).to_string())
    print(f"with agor_id: {out['agor_id'].notna().sum():,} ({out['agor_id'].notna().mean():.2%})")
    early = out[out["before_agor_id"]].groupby("agency_canonical").size()
    print(f"notices older than the first snapshot of their agor_id: {early.to_dict()}")
    limited = set(crosswalk.loc[crosswalk["agor_id_use"] == "current_identity_only", "agency_canonical"])
    if set(early.index) & set(crosswalk["agency_canonical"]) != limited:
        bad.append("agor_id_use does not agree with the dates of the notices")
    print("\n".join(f"PROBLEM: {b}" for b in bad) or "All checks passed.")
    return 1 if bad else 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
