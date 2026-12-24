"""Tests of acquisition, R2 state, paid classification, release checks and messages.

Offline: R2, the source host and the Anthropic API are stand-ins, and every test works in
its own temporary folder. All notices are invented.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import re
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import mock

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))
import notify
import r2_sync
import release_io
import requests


def load(filename):
    spec = importlib.util.spec_from_file_location("p" + filename[:-3], ROOT / "pipeline" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


download, parse, classify, check = map(load, (
    "01_download.py", "02_parse.py", "08_classify_job_family.py", "10_check_release.py"))


class S3Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    """The few S3 calls that r2_sync uses, with ETags and conditional writes."""
    exceptions = NS(ClientError=S3Error)

    def __init__(self):
        self.objects, self.meta = {}, {}

    def etag(self, key):
        return hashlib.md5(self.objects[key]).hexdigest()

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise S3Error("NoSuchKey")
        return {"Body": io.BytesIO(self.objects[Key]), "ETag": f'"{self.etag(Key)}"'}

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise S3Error("404")
        return {"ETag": f'"{self.etag(Key)}"', "Metadata": self.meta.get(Key, {})}

    def put_object(self, Bucket, Key, Body, IfMatch=None, IfNoneMatch=None):
        if (IfNoneMatch and Key in self.objects) or (IfMatch and self.etag(Key) != IfMatch):
            raise S3Error("PreconditionFailed")
        self.objects[Key] = Body

    def upload_file(self, Filename, Bucket, Key, Config=None, ExtraArgs=None):
        self.objects[Key] = Path(Filename).read_bytes()
        self.meta[Key] = (ExtraArgs or {}).get("Metadata", {})

    def download_file(self, Bucket, Key, Filename):
        Path(Filename).write_bytes(self.get_object(Bucket, Key)["Body"].read())

    def copy_object(self, Bucket, Key, Metadata, **_):
        self.meta[Key] = Metadata

    def list_objects_v2(self, Bucket, Prefix, **_):
        return {"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(folder.name)
        for d in ("data/pdfs", "data/release", "data/previous"):
            Path(d).mkdir(parents=True)
        self.private, self.public = FakeS3(), FakeS3()
        self.patch(r2_sync, "_private", lambda: (self.private, "private"))
        self.patch(r2_sync, "_public", lambda: (self.public, "public"))
        self.env(GITHUB_ACTIONS="true", GITHUB_RUN_ID="100", GITHUB_RUN_ATTEMPT="1")
        self.patch(__import__("time"), "sleep", lambda s: None)
        self.out = io.StringIO()
        for stream in (contextlib.redirect_stdout, contextlib.redirect_stderr):
            manager = stream(self.out)
            manager.__enter__()
            self.addCleanup(manager.__exit__, None, None, None)

    def patch(self, target, name, value):
        p = mock.patch.object(target, name, value)
        p.start()
        self.addCleanup(p.stop)

    def env(self, **values):
        p = mock.patch.dict(os.environ, values)
        p.start()
        self.addCleanup(p.stop)

    def refused(self, function, *args, **kwargs):
        with self.assertRaises(SystemExit):
            function(*args, **kwargs)


# ── Acquisition ───────────────────────────────────────────────────────────────

class Host:
    """Stand-in for the source. files: names it has. broken: names that give 503."""
    def __init__(self, files=(), broken=(), absent_code=404, body=b"%PDF-1.4 x"):
        self.files, self.broken, self.absent_code, self.body = set(files), set(broken), absent_code, body
        self.headers, self.heads, self.gets = {}, [], []

    def name(self, url):
        return url.rsplit("/", 1)[1].replace("+", " ")

    def head(self, url, **_):
        self.heads.append(self.name(url))
        name = self.name(url)
        return NS(status_code=503 if name in self.broken else 200 if name in self.files else self.absent_code)

    def get(self, url, **_):
        self.gets.append(self.name(url))
        return NS(raise_for_status=lambda: None, headers={"Content-Length": "10"},
                  iter_content=lambda chunk_size: [self.body])


MONDAY = "PS45 Daily Gazette Monday - 09 November 2026.pdf"
THURSDAY = {"daily": "PS46 Daily Gazette Thursday - 12 November 2026.pdf",
            "weekly_vacancy": "PS46 Weekly Gazette Thursday (Vacancy Notices)  - 12 November 2026.pdf",
            "weekly_outcome": "PS46 Weekly Gazette Thursday (Outcome Notices)  - 12 November 2026.pdf"}


class Download(Case):
    def run_on(self, host, days, today=date(2026, 12, 24)):
        self.patch(download.requests, "Session", lambda: host)
        self.patch(download, "date", type("D", (date,), {"today": classmethod(lambda c: today)}))
        self.patch(download, "_business_days", lambda a, b: [date.fromisoformat(d) for d in days])
        return download.run_download(year_start=2026, year_end=2026)

    def rows(self):
        return {(r["gazette_date"], r["gazette_type"]): r["status"]
                for r in download._load_manifest().values()}

    def test_absent_is_not_failed(self):
        self.run_on(Host(files=[THURSDAY["daily"]]), ["2026-11-10", "2026-11-12"])
        self.assertEqual(self.rows()[("2026-11-10", "none")], "not_found")

    def test_failed_probe_is_tried_again_whatever_its_age(self):
        name = download._candidates(date(2026, 11, 9))[0][1]
        self.assertEqual(self.run_on(Host(broken=[name]), ["2026-11-09"]), 1)
        self.assertEqual(self.rows(), {("2026-11-09", "daily"): "error"})
        self.assertEqual(self.run_on(Host(files=[name]), ["2026-11-09"]), 0)
        self.assertEqual(self.rows(), {("2026-11-09", "daily"): "downloaded"})

    def test_failed_weekly_probe_is_kept_beside_a_found_daily(self):
        weekly = [n for _, n, t in download._candidates(date(2026, 11, 12)) if t == "weekly_vacancy"]
        self.run_on(Host(files=[THURSDAY["daily"]], broken=weekly), ["2026-11-12"])
        self.assertEqual(self.rows()[("2026-11-12", "weekly_vacancy")], "error")
        again = Host(files=weekly[:1])
        self.run_on(again, ["2026-11-12"])
        self.assertEqual(self.rows()[("2026-11-12", "weekly_vacancy")], "downloaded")
        self.assertFalse([n for n in again.heads if "Daily" in n], "a held type was requested again")

    def test_403_means_absent_only_if_the_host_serves_files(self):
        self.assertEqual(self.run_on(Host(absent_code=403), ["2026-11-09"]), 0)
        self.assertEqual(self.rows()[("2026-11-09", "none")], "error")
        again = Host(absent_code=403)
        self.run_on(again, ["2026-11-09"])
        self.assertTrue(again.heads, "a 403 date was not tried again")
        found = download._candidates(date(2026, 11, 10))[0][1]
        self.run_on(Host(files=[found], absent_code=403), ["2026-11-09", "2026-11-10"])
        self.assertEqual(self.rows()[("2026-11-09", "none")], "not_found")

    def test_only_403_stops_the_run_if_a_weekly_issue_was_due(self):
        self.assertEqual(self.run_on(Host(absent_code=403), ["2026-12-23", "2026-12-24"]), 0)
        self.assertEqual(self.run_on(Host(absent_code=403), ["2026-11-12"]), 1)
        check = load("10_check_release.py")
        for n in range(800):
            d = date(2026, 1, 1) + timedelta(days=n)
            self.assertEqual(download.weekly_issue_due(d), d.weekday() == 3 and not check.is_christmas(d))

    def test_metadata_lists_unresolved_dates(self):
        self.run_on(Host(absent_code=403), ["2026-12-23", "2026-12-24"])
        self.run_on(Host(), ["2026-12-25"])      # answered as absent
        out = Path("data/release_test")
        release_io.write_release(pd.DataFrame({"gazette_date": ["2026-12-22"]}), "test", out)
        meta = json.loads((out / "aps_gazette_vacancies.meta.json").read_text())
        self.assertEqual(meta["unresolved_gazette_dates"], "2026-12-23, 2026-12-24")

    def test_incomplete_or_wrong_body_is_not_a_document(self):
        name = download._candidates(date(2026, 11, 9))[0][1]
        for body in (b"%PDF-", b"<html>...."[:10]):
            self.run_on(Host(files=[name], body=body), ["2026-11-09"])
            self.assertEqual(self.rows()[("2026-11-09", "daily")], "error")
            self.assertEqual(os.listdir("data/pdfs"), [])

    def test_known_dates_and_local_files_are_not_requested(self):
        name = download._candidates(date(2026, 11, 9))[0][1]
        Path("data/pdfs", name).write_bytes(b"%PDF-")
        host = Host()
        self.run_on(host, ["2026-11-09"])
        self.assertNotIn(name, host.heads)
        again = Host()
        self.run_on(again, ["2026-11-09"])
        self.assertEqual(again.heads, [])


# ── R2 state ──────────────────────────────────────────────────────────────────

FIELDS = ["gazette_date", "gazette_id", "gazette_type", "filename", "url", "status"]


class State(Case):
    def seed(self, names=(MONDAY,), counts=(3,)):
        """A small state, in R2 and pulled to this run."""
        rows = [r2_sync.describe_pdf(n) for n in names]
        raw = pd.DataFrame([{"gazette_id": r["gazette_id"], "gazette_date": r["gazette_date"],
                             "gazette_type": r["gazette_type"], "vacancy_no": f"VN-{i}{j}"}
                            for i, (r, c) in enumerate(zip(rows, counts)) for j in range(c)])
        raw.to_parquet("data/gazette_vacancies_raw.parquet")
        pd.DataFrame([{**{k: r[k] for k in FIELDS[:4]}, "record_count": c, "vn_count": c, "status": "parsed"}
                      for r, c in zip(rows, counts)]).to_csv("data/parse_log.csv", index=False)
        pd.DataFrame(rows)[FIELDS].to_csv("data/manifest.csv", index=False)
        pd.DataFrame([{"filename": n, "sha256": hashlib.sha256(b"%PDF-").hexdigest(), "bytes": 5}
                      for n in names]).to_csv("data/pdf_hashes.csv", index=False)
        pd.DataFrame([{"gazette_id": "PS45", "vacancy_no": "VN-00", "job_family": "POLICY"}]
                     ).to_parquet("data/job_family_classifications.parquet")
        for name, local in r2_sync.STATE:
            if Path(local).exists():
                self.private.objects[name] = Path(local).read_bytes()
        for n in names:
            self.private.objects[f"pdfs/{n}"] = b"%PDF-"
        r2_sync.pull()

    def test_lock_excludes_another_run_and_expires(self):
        r2_sync.lock()
        self.env(GITHUB_RUN_ID="200")
        self.refused(r2_sync.lock)
        r2_sync.unlock()                                  # not ours: no effect
        self.assertEqual(json.loads(self.private.objects[r2_sync.LOCK_KEY])["run"], "100-1")
        held = json.loads(self.private.objects[r2_sync.LOCK_KEY])
        held["expires"] = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
        self.private.objects[r2_sync.LOCK_KEY] = json.dumps(held).encode()
        r2_sync.lock()
        r2_sync.unlock()
        self.env(GITHUB_RUN_ID="300")
        r2_sync.lock()

    def test_two_runs_at_the_same_moment(self):
        read = r2_sync._read
        def slow(s3, bucket, key):                        # the other run writes after our read
            result = read(s3, bucket, key)
            s3.objects[key] = b'{"state": "held", "run": "200-1", "expires": "2999-01-01T00:00:00+00:00"}'
            return result
        self.patch(r2_sync, "_read", slow)
        self.refused(r2_sync.lock)

    def test_no_write_from_a_local_computer_or_without_the_lock(self):
        self.seed()
        before = dict(self.private.objects)
        for command in (r2_sync.push_state, r2_sync.push_pdfs, r2_sync.store_candidate, r2_sync.publish):
            self.refused(command)
        self.env(GITHUB_ACTIONS="")
        for command in (r2_sync.lock, r2_sync.push_state, r2_sync.push_pdfs, r2_sync.publish):
            self.refused(command)
        self.assertEqual(self.private.objects, before)

    def test_state_is_not_overwritten_after_another_writer(self):
        self.seed()
        r2_sync.lock()
        self.private.objects["manifest.csv"] += b"2026-11-10,,none,,,not_found\n"
        self.refused(r2_sync.push_state)
        self.assertIn("another writer", self.out.getvalue())

    def test_state_cannot_shrink(self):
        self.seed([MONDAY, THURSDAY["daily"]], [3, 2])
        r2_sync.lock()
        log = pd.read_csv("data/parse_log.csv")
        log.loc[0, "record_count"] = 2
        log.to_csv("data/parse_log.csv", index=False)
        self.refused(r2_sync.push_state)
        self.assertIn("would lose", self.out.getvalue())

    def test_unchanged_state_can_be_saved(self):
        self.seed()
        r2_sync.lock()
        r2_sync.push_state()
        r2_sync.push_state("classification")

    def test_pdfs_of_an_interrupted_run_are_not_requested_again(self):
        self.seed()
        self.private.objects[f"pdfs/{THURSDAY['daily']}"] = b"%PDF-"
        r2_sync.reconcile()
        rows = {(r["gazette_date"], r["gazette_type"]): r["status"] for r in download._load_manifest().values()}
        self.assertEqual(rows[("2026-11-12", "daily")], "downloaded")
        # The weekly issues of that date are still to be looked for.
        self.assertEqual(rows[("2026-11-12", "weekly_vacancy")], "error")
        self.assertEqual(os.listdir("data/pdfs"), [THURSDAY["daily"]])   # only what needs parsing

    def test_pdf_lost_from_r2_is_fetched_again(self):
        self.seed()
        del self.private.objects[f"pdfs/{MONDAY}"]
        r2_sync.reconcile()
        self.assertEqual({r["status"] for r in download._load_manifest().values()}, {"error"})

    def test_second_copy_under_another_number_is_ignored(self):
        self.seed()
        self.private.objects[f"pdfs/{MONDAY.replace('PS45', 'PS46')}"] = b"%PDF-"
        before = Path("data/manifest.csv").read_text().split()
        r2_sync.reconcile()
        self.assertEqual(Path("data/manifest.csv").read_text().split(), before)

    def test_restored_pdf_must_match_its_hash(self):
        self.seed()
        self.private.objects[f"pdfs/{MONDAY}"] = b"%PDF-changed"
        self.refused(r2_sync.reconcile, everything=True)

    def fake_parser(self, counts):
        def fake(path, gid, day):
            n = counts[Path(path).name]
            return [{"gazette_id": gid, "gazette_date": day, "vacancy_no": f"VN-9{i}"} for i in range(n)], n
        self.patch(parse, "parse_gazette", fake)
        for n in counts:
            Path("data/pdfs", n).write_bytes(b"%PDF-")

    def test_rows_of_an_interrupted_run_are_replaced(self):
        self.seed([MONDAY, THURSDAY["daily"]], [3, 2])
        log = pd.read_csv("data/parse_log.csv")
        log[log["filename"] == MONDAY].to_csv("data/parse_log.csv", index=False)  # rows saved, log not
        self.fake_parser({THURSDAY["daily"]: 2})
        parse.parse_gazette_batch()
        self.assertEqual(len(pd.read_parquet("data/gazette_vacancies_raw.parquet")), 5)

    def test_full_reparse_needs_every_pdf_and_every_notice(self):
        self.seed()
        self.refused(parse.parse_gazette_batch, full=True)              # PDF not restored
        self.assertTrue(Path("data/parse_log.csv").exists())
        self.fake_parser({MONDAY: 2})
        self.refused(parse.parse_gazette_batch, full=True)              # had 3 notices


# ── Paid classification ───────────────────────────────────────────────────────

def notices(n, **values):
    return pd.DataFrame([{**{
        "gazette_id": "PS45", "gazette_date": "2026-11-09", "vacancy_no": f"VN-{i}",
        "job_title": "Officer", "classification_code": "APS 5", "division": "Unit", "branch": None,
        "description_clean": "Work. " * 200, "duties_text": None, "agency_canonical": "Agency",
        "first_gazetted_date": "2026-11-09"}, **values} for i in range(n)])


class Api:
    """Stand-in for the Anthropic client. Counts what would be paid for."""
    def __init__(self, status="ended", lose_reply=False, fail_after=None):
        self.status, self.lose_reply, self.fail_after = status, lose_reply, fail_after
        self.batches, self.paid = {}, 0
        self.messages = NS(create=self.create, batches=NS(
            create=self.submit, retrieve=lambda i: self.view(i), results=self.results,
            list=lambda limit: [self.view(i) for i in reversed(self.batches)]))
        self.with_options = lambda **_: self

    def reply(self):
        return NS(content=[NS(text='{"job_family": "POLICY", "confidence": "high"}')])

    def create(self, **_):
        if self.fail_after is not None and self.paid >= self.fail_after:
            raise KeyboardInterrupt                       # the runner stops
        self.paid += 1
        return self.reply()

    def submit(self, requests):
        self.paid += len(requests)
        self.batches[f"batch_{len(self.batches)}"] = (requests, datetime.now(timezone.utc))
        if self.lose_reply:
            self.lose_reply = False
            raise ConnectionError
        return NS(id=f"batch_{len(self.batches) - 1}")

    def view(self, i):
        n, done = len(self.batches[i][0]), self.status == "ended"
        return NS(id=i, processing_status=self.status, archived_at=None, created_at=self.batches[i][1],
                  request_counts=NS(processing=0 if done else n, succeeded=n if done else 0,
                                    errored=0, canceled=0, expired=0))

    def results(self, i):
        return [NS(custom_id=r["custom_id"], result=NS(type="succeeded", message=self.reply()))
                for r in self.batches[i][0]]


class Classify(Case):
    def setUp(self):
        super().setUp()
        self.patch(classify, "PROMPT_PATH", ROOT / "prompts/job_family_system.txt")
        self.patch(classify, "PROMPT_VERSIONS_PATH", ROOT / "prompts/versions.json")
        self.written = []
        self.patch(classify, "join_and_write_release", lambda df, clf: self.written.append(clf))

    def go(self, api, df, **options):
        df.to_parquet("data/release/aps_gazette_vacancies.parquet")
        self.patch(classify, "make_client", lambda: api)
        classify.run(poll_timeout=0, **options)

    def classified(self):
        return int(pd.read_parquet("data/job_family_classifications.parquet")["job_family"].notna().sum())

    def test_no_paid_requests(self):
        api = Api()
        with self.assertRaises(SystemExit):
            self.go(api, notices(3), no_paid_requests=True)
        self.assertEqual((api.paid, self.written), (0, []))
        self.go(api, notices(3), mode="batch")
        paid = api.paid
        self.go(api, notices(3), no_paid_requests=True)      # everything has a result
        self.assertEqual((api.paid, len(self.written)), (paid, 2))

    def test_open_batch_is_collected_and_not_paid_twice(self):
        api = Api(status="in_progress")
        self.go(api, notices(5), mode="batch")            # time limit reached, batch still open
        self.assertEqual((api.paid, classify.load_batches()[0]["status"]), (5, "open"))
        self.go(api, notices(5), mode="batch")            # still open: nothing is submitted
        self.assertEqual(api.paid, 5)
        api.status = "ended"
        self.go(api, notices(7), mode="batch")            # collected, and only 2 new rows paid
        self.assertEqual((api.paid, self.classified()), (7, 7))

    def test_batch_whose_id_was_lost_is_found(self):
        api = Api(lose_reply=True)
        self.go(api, notices(5), mode="batch")
        self.assertEqual((api.paid, self.classified()), (5, 5))

    def test_run_that_stopped_while_submitting(self):
        api = Api()
        self.patch(classify, "find_submitted", mock.Mock(side_effect=KeyboardInterrupt))
        api.lose_reply = True
        with self.assertRaises(KeyboardInterrupt):
            self.go(api, notices(5), mode="batch")
        self.assertEqual(classify.load_batches()[0]["status"], "submitting")
        mock.patch.stopall()
        self.setUp_after_stop(api)
        self.assertEqual((api.paid, self.classified()), (5, 5))

    def setUp_after_stop(self, api):
        self.patch(classify, "PROMPT_PATH", ROOT / "prompts/job_family_system.txt")
        self.patch(classify, "PROMPT_VERSIONS_PATH", ROOT / "prompts/versions.json")
        self.patch(classify, "join_and_write_release", lambda df, clf: None)
        self.go(api, notices(5), mode="batch")

    def test_synchronous_results_survive_a_stop(self):
        api = Api(fail_after=120)
        with self.assertRaises(KeyboardInterrupt):
            self.go(api, notices(130), mode="sync")
        self.assertEqual(self.classified(), 100)
        api.fail_after = None
        self.go(api, notices(130), mode="sync")
        self.assertEqual((api.paid, self.classified()), (150, 130))

    def test_each_point_is_saved_to_r2(self):
        saved = []
        self.patch(r2_sync, "push_state", lambda group: saved.append(
            [b["status"] for b in classify.load_batches()]))
        self.go(Api(), notices(3), mode="batch", persist_to_r2=True)
        self.assertEqual(saved[:2], [["submitting"], ["open"]])
        self.assertEqual(saved[-1], ["done"])

    def test_old_results_are_kept(self):
        old = pd.DataFrame([{"gazette_id": "PS45", "vacancy_no": f"VN-{i}", "job_family": "LEGAL",
                             "job_family_classified_at": "2026-11-10T00:00:00+00:00"} for i in range(4)])
        old.to_parquet("data/job_family_classifications.parquet")
        api = Api()
        self.go(api, notices(4))                          # older file, without input hashes
        self.go(api, notices(4, description_clean="Work. " * 199 + "Call [name redacted]."))
        self.go(api, notices(4, gazette_id="PS46"))       # weekly issue with another PS number
        self.assertEqual(api.paid, 0)
        self.go(api, notices(4, description_clean="Work. " * 20))   # material change
        self.assertEqual(api.paid, 4)

    def test_number_used_again_in_a_later_year_is_a_new_notice(self):
        pd.DataFrame([{"gazette_id": "PS10", "vacancy_no": "VN-0", "job_family": "LEGAL",
                       "job_family_classified_at": "2025-03-01T00:00:00+00:00"}]
                     ).to_parquet("data/job_family_classifications.parquet")
        api = Api()
        self.go(api, notices(1))
        self.assertEqual(api.paid, 1)


# ── Release check, publication and messages ───────────────────────────────────

BOUNDS = {"known_absent_weekly": [], "max_new_notices_per_week": 600, "max_null_descriptions": 0,
          "max_changed_pct_same_version": 0.5, "max_changed_pct_new_version": 10, "max_unclassified": 0}


class Release(Case):
    def build(self, n=100, end="2026-11-12", version="1.11.0", **values):
        df = notices(n, gazette_date=end, gazette_pdf_sha256="a", job_family="POLICY",
                     agency="Agency", salary_min=1.0, salary_max=2.0, closing_date="x",
                     description="Work.", **values)
        return df, {"dataset_version": version, "schema_version": "1", "row_count": str(n),
                    "build_timestamp_utc": "t", "git_sha": "g", "poppler_version": "p",
                    "redaction_method_version": "r", "boilerplate_method_version": "b",
                    "job_family_prompt_version": "j", "corpus_max_gazette_date": end,
                    "pipeline_stage": "08_classify_job_family"}

    def fails(self, new, old=None, manifest=None, today=date(2026, 11, 13)):
        df, meta = new
        prev, prev_meta = old or self.build(90, "2026-11-05")
        rows = manifest if manifest is not None else [
            {"gazette_date": str(d), "gazette_type": "weekly_vacancy", "filename": str(d), "status": "downloaded"}
            for d in (date(2026, 10, 8) + timedelta(days=7 * i) for i in range(6))]
        log = pd.DataFrame([{"filename": r["filename"], "status": "parsed"} for r in rows if r["filename"]])
        findings, _ = check.evaluate(df, prev, meta, prev_meta, [(c, "") for c in df], [(c, "") for c in prev],
                                     pd.DataFrame(rows), log, BOUNDS, today)
        return [f.label for f in findings if f.severity == "FAIL"]

    def test_good_release_passes(self):
        self.assertEqual(self.fails(self.build()), [])

    def test_faults_withhold(self):
        good, meta = self.build()
        for label, df, m in (
            ("notices of the public release are missing", *self.build(80)),
            ("row_count", good, {**meta, "row_count": "7"}),
            ("build is not complete", good, {**meta, "pipeline_stage": "06_build_release"}),
            ("metadata value absent", good, {**meta, "redaction_method_version": "unknown"}),
            ("duplicate vacancy_no", good.assign(vacancy_no=["VN-1"] + list(good.vacancy_no[1:])), meta),
            ("first_gazetted_date changed", good.assign(first_gazetted_date="2025-01-01"), meta),
            ("notices without a description", good.assign(description=None), meta),
            ("notices not classified yet", good.assign(job_family=None), meta),
            ("salary_max changed in too many notices", good.assign(salary_max=9.0), meta),
            ("contact details in description", good.assign(description="Call 0400 000 000."), meta),
        ):
            with self.subTest(label):
                self.assertIn(label, self.fails((df, m)))
        self.assertIn("columns changed without a new schema_version",
                      self.fails((good.assign(extra=1), meta)))
        self.assertIn("dataset_version goes back", self.fails(self.build(version="1.9.0")))

    def test_missing_weekly_issue_withholds_but_christmas_does_not(self):
        self.assertIn("no weekly issue for a Thursday", self.fails(self.build(), manifest=[
            {"gazette_date": "2026-11-12", "gazette_type": "weekly_vacancy", "filename": "x", "status": "downloaded"}]))
        self.assertTrue(check.is_christmas(date(2026, 12, 24)) and check.is_christmas(date(2027, 1, 7)))
        self.assertFalse(check.is_christmas(date(2026, 12, 17)))

    def write_release(self, stage="08_classify_job_family", verdict="pass"):
        files = []
        for name in r2_sync.RELEASE_FILES[:2]:
            Path("data/release", name).write_bytes(b"x" + name.encode())
            files.append({"key": name, "sha256": hashlib.sha256(b"x" + name.encode()).hexdigest()})
        Path("data/release", r2_sync.RELEASE_FILES[2]).write_text(json.dumps({
            "pipeline_stage": stage, "row_count": "5", "corpus_max_gazette_date": "2026-11-12", "files": files}))
        r2_sync.CHECK_REPORT.write_text(json.dumps({"verdict": verdict, "parquet_sha256": files[0]["sha256"]}))

    def test_only_a_checked_complete_build_is_published(self):
        r2_sync.lock()
        for bad in ({"stage": "06_build_release"}, {"verdict": "withheld"}):
            self.write_release(**bad)
            self.refused(r2_sync.publish)
        self.write_release()
        Path("data/release", r2_sync.RELEASE_FILES[0]).write_bytes(b"other build")
        self.refused(r2_sync.publish)
        self.assertEqual(self.public.objects, {})
        self.write_release()
        r2_sync.publish()
        self.assertIn("gazette/aps_gazette_vacancies.parquet", self.public.objects)

    def test_later_issues_are_read_before_publication(self):
        """The release ends on 2026-11-12. Only later issues without a notice may be in the archive."""
        r2_sync.lock()
        self.write_release()
        head = "Australian Public Service Gazette\n"
        self.patch(r2_sync, "_pdf_text", lambda body: body.decode())
        last, later, latest = (f"pdfs/PS46 Daily Gazette - {d} November 2026.pdf" for d in ("12", "13", "16"))
        self.private.objects[last] = b"not read: the release has this date"
        for label, first, second in (
            ("notice in the latest", head, head + "Vacancy VN-0000001"),
            ("notice in an earlier one", head + "Vacancy VN-0000001", head),
            ("no text", head, ""),
            ("not an issue", head, "Some other text"),
        ):
            with self.subTest(label):
                self.private.objects.update({later: first.encode(), latest: second.encode()})
                self.refused(r2_sync.publish)
                self.assertEqual(self.public.objects, {})
        promotion = head + "Promotion Notice\nAdvertised\n\nVN-0000001 : PS1 Daily Gazette"
        self.private.objects.update({later: head.encode(), latest: promotion.encode()})
        self.public.objects["snapshots/aps_gazette_vacancies-20261105.meta.json"] = b'{"row_count": "6"}'
        self.refused(r2_sync.publish)              # the row count check still applies
        self.public.objects["snapshots/aps_gazette_vacancies-20261105.meta.json"] = b'{"row_count": "5"}'
        r2_sync.publish()
        self.assertIn("gazette/aps_gazette_vacancies.parquet", self.public.objects)

    def test_damaged_pdf_is_not_an_issue_without_notices(self):
        self.private.objects["pdfs/x"] = b"%PDF-1.4 damaged"
        self.assertIsNone(r2_sync._notices_in_pdf(self.private, "private", "pdfs/x"))
        self.assertIsNone(r2_sync._notices_in_pdf(self.private, "private", "pdfs/absent"))

    def test_stored_candidate_is_what_gets_published(self):
        r2_sync.lock()
        self.write_release()
        r2_sync.store_candidate()
        self.assertEqual(self.public.objects, {})
        Path("data/release", r2_sync.RELEASE_FILES[0]).write_bytes(b"a later build")
        r2_sync.fetch_candidate("100-1")
        r2_sync.publish()
        self.assertEqual(self.public.objects["gazette/aps_gazette_vacancies.parquet"],
                         self.private.objects["candidates/100-1/aps_gazette_vacancies.parquet"])
        self.refused(r2_sync.fetch_candidate, "../100")

    def test_messages_name_the_part_that_failed(self):
        for step, part in (("download", "acquisition"), ("parse", "processing"),
                           ("classify", "candidate generation"), ("publish", "publication")):
            title, text = notify.describe({"lock": {"outcome": "success"}, step: {"outcome": "failure"}}, None)
            self.assertIn(part, title)
        title, text = notify.describe({"check": {"outcome": "failure"}}, {
            "findings": [{"severity": "FAIL", "label": "duplicate vacancy_no", "detail": "2"}]})
        self.assertIn("withheld", title)
        self.assertIn("duplicate vacancy_no", text)

    def test_rebuild_reaches_no_source_and_pays_for_nothing(self):
        workflow = (ROOT / ".github/workflows/update_dataset.yml").read_text()
        steps = {re.search(r"id: (\w+)", s)[1]: s for s in workflow.split("      - name: ") if "        id: " in s}
        for step in ("reconcile", "download", "parse", "save_state"):
            self.assertIn("if: env.MODE == 'candidate' || env.MODE == 'weekly'\n", steps[step], step)
        self.assertIn("steps.reconcile.outcome == 'success'", steps["archive"])
        self.assertIn("steps.archive.outcome == 'success'", steps["save_acquisition"])
        self.assertIn("if: env.MODE == 'weekly' || env.MODE == 'publish-candidate'\n", steps["publish"])
        self.assertIn("--no-paid-requests", steps["classify"])
        self.assertIn("inputs.mode != 'rebuild-candidate' && secrets.ANTHROPIC_API_KEY", workflow)

    def test_workflow_and_messages_agree(self):
        workflow = (ROOT / ".github/workflows/update_dataset.yml").read_text()
        ids = re.findall(r"^        id: (\w+)$", workflow, re.M)
        self.assertEqual(ids, [i for i in notify.PARTS if i in ids])
        self.assertEqual(set(ids), set(notify.PARTS))
        for command in re.findall(r"python pipeline/r2_sync\.py ([a-z-]+)", workflow):
            self.assertIn(f'"{command}"', (ROOT / "pipeline/r2_sync.py").read_text())
        self.assertIn("vars.GAZETTE_SCHEDULE == 'on'", workflow)


if __name__ == "__main__":
    unittest.main()
