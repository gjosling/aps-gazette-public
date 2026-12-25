"""Tests of correct_snapshots.py. Offline: R2 is a stand-in, and all notices are invented."""

import json
import re
import sys
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_production as production
import correct_snapshots as snapshots
import r2_sync

TEXT = "Contact Jordan Exampleton on 02 5550 1234 or jordan@example.gov.au. The salary is $90,000."


class S3(production.FakeS3):
    deleted = ()

    def delete_object(self, Bucket, Key):
        self.deleted += (Key,)
        self.objects.pop(Key, None)


class Snapshots(production.Case):
    def setUp(self):
        super().setUp()
        self.private, self.public = S3(), S3()
        for day in ("20260706", "20261030"):
            self.add(day)
        self.add("20261224", redaction_method_version="2026-12-v3")
        self.before = dict(self.public.objects)
        r2_sync.lock()

    def key(self, day, end):
        return f"snapshots/aps_gazette_vacancies-{day}{end}"

    def add(self, day, text=TEXT, **meta):
        df = production.notices(4, description=text, description_clean=text, salary_max=90000.0)
        df.loc[3, ["description", "description_clean"]] = ["Nothing to see.", None]
        table = pa.Table.from_pandas(df, preserve_index=False).replace_schema_metadata(
            {b"aps_gazette:dataset_version": b"1.10.0"})
        pq.write_table(table, "x.parquet")
        side = {"dataset_version": "1.10.0", "row_count": "4", **meta, "files": [
            {"key": "aps_gazette_vacancies.parquet", "sha256": r2_sync._sha256_file(Path("x.parquet"))}]}
        self.public.objects[self.key(day, ".parquet")] = Path("x.parquet").read_bytes()
        self.public.objects[self.key(day, ".meta.json")] = json.dumps(side).encode()

    def meta(self, day, end=".meta.json"):
        return json.loads(self.public.objects[self.key(day, end)])

    def test_check_writes_nothing(self):
        private = dict(self.private.objects)
        self.assertEqual(snapshots.main("check"), 0)
        self.assertEqual((self.public.objects, self.private.objects), (self.before, private))
        self.assertNotIn("20261224", self.out.getvalue())
        self.assertNotIn("Exampleton", self.out.getvalue())

    def test_publish_corrects_and_removes_nothing(self):
        self.assertEqual(snapshots.main("publish"), 0)
        for key, body in self.before.items():
            self.assertEqual(self.public.objects[key], body, key)
            if "20261224" not in key:
                self.assertEqual(self.private.objects["withdrawn/public-" + key], body, key)
        self.assertNotIn(self.key("20261224", "-r1.parquet"), self.public.objects)
        Path("old").write_bytes(self.before[self.key("20260706", ".parquet")])
        Path("new").write_bytes(self.public.objects[self.key("20260706", "-r1.parquet")])
        old, new = pq.read_table("old"), pq.read_table("new")
        self.assertTrue(new.schema.equals(old.schema))
        self.assertEqual([c for c in old.column_names if not old[c].equals(new[c])],
                         ["description_clean", "description"])
        self.assertEqual(new["description"].to_pylist()[2:], [
            "Contact [name redacted] on [phone redacted] or [email redacted]. The salary is $90,000.", "Nothing to see."])
        self.assertIsNone(new["description_clean"].to_pylist()[3])
        side = self.meta("20260706", "-r1.meta.json")
        self.assertEqual(side["original_sha256"], snapshots.parquet_sha(self.meta("20260706")))
        self.assertEqual((side["dataset_version"], side["row_count"], side["redaction_revision"]), ("1.10.0", "4", "1"))
        embedded = {k.decode(): v.decode() for k, v in new.schema.metadata.items()}
        self.assertEqual(embedded["aps_gazette:dataset_version"], "1.10.0")
        self.assertEqual(embedded["aps_gazette:original_sha256"], side["original_sha256"])
        # A second run changes nothing.
        done = dict(self.public.objects)
        self.assertEqual(snapshots.main("publish"), 0)
        self.assertEqual(self.public.objects, done)

    def test_withdraw_needs_both_copies(self):
        self.assertEqual(snapshots.main("withdraw"), 1)
        self.assertEqual(self.public.objects, self.before)
        snapshots.main("publish")
        original = "withdrawn/public-" + self.key("20260706", ".parquet")
        for store, key in ((self.private, original), (self.public, self.key("20260706", "-r1.parquet"))):
            with self.subTest(key):
                good = store.objects[key]
                store.objects[key] = good + b"x"
                self.assertEqual(snapshots.main("withdraw", "20260706"), 1)
                store.objects[key] = good
                self.assertEqual(self.public.deleted, ())

    def test_withdraw_removes_only_the_originals(self):
        snapshots.main("publish")
        self.assertEqual(snapshots.main("withdraw", "20260706"), 0)
        self.assertEqual(self.public.deleted, (self.key("20260706", ".parquet"),))
        self.assertEqual(snapshots.main("withdraw"), 0)
        self.assertEqual(self.public.deleted, tuple(self.key(d, ".parquet") for d in ("20260706", "20261030")))
        side = self.meta("20261030")
        self.assertEqual((side["status"], side["row_count"], side["replaced_by"]),
                         ("withdrawn", "4", "aps_gazette_vacancies-20261030-r1.parquet"))
        self.assertIn(self.key("20261224", ".parquet"), self.public.objects)
        for command in ("withdraw", "publish", "check"):
            self.assertEqual(snapshots.main(command), 0)
        self.assertEqual(len(self.public.deleted), 2)

    def test_withdraw_continues_after_a_stop(self):
        snapshots.main("publish")
        with production.mock.patch.object(self.public, "delete_object", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                snapshots.main("withdraw", "20260706")
        self.assertEqual(self.meta("20260706")["status"], "withdrawn")
        self.assertEqual(snapshots.main("withdraw", "20260706"), 0)
        self.assertNotIn(self.key("20260706", ".parquet"), self.public.objects)

    def test_a_bad_copy_stops_and_the_others_continue(self):
        self.public.objects[self.key("20260706", ".parquet")] += b"x"
        self.assertEqual(snapshots.main("publish"), 1)
        self.assertNotIn(self.key("20260706", "-r1.parquet"), self.public.objects)
        self.assertIn(self.key("20261030", "-r1.parquet"), self.public.objects)

    def test_text_that_the_redaction_misses_is_not_published(self):
        with production.mock.patch.object(snapshots.redaction, "redact_frame",
                                          lambda df: {c: 0 for c in df.columns}):
            self.assertEqual(snapshots.main("publish"), 1)
        self.assertEqual(self.public.objects, self.before)
        self.assertIn("independent contact check", self.out.getvalue())

    def test_other_changes_are_problems(self):
        table = pq.read_table("x.parquet")
        def write(column, values):
            i = table.schema.get_field_index(column)
            pq.write_table(table.set_column(i, table.schema.field(i), pa.array(values, table.schema.field(i).type)), "y")
            return " ".join(snapshots.problems(Path("x.parquet"), Path("y"), 4))
        self.assertIn("salary_max changed", write("salary_max", [1.0] * 4))
        self.assertIn("without a redaction mark", write("description", ["Shorter."] * 4))
        pq.write_table(table.slice(1), "y")
        self.assertIn("rows", snapshots.problems(Path("x.parquet"), Path("y"), 4)[0])
        pq.write_table(table.drop(["salary_max"]), "y")
        self.assertIn("columns", snapshots.problems(Path("x.parquet"), Path("y"), 4)[0])

    def test_writes_need_the_workflow_and_the_lock(self):
        self.refused(snapshots.main, "publish", "2026-07-06")
        self.refused(snapshots.main, "publish", "20260101")
        r2_sync.unlock()
        for command in ("publish", "withdraw"):
            self.refused(snapshots.main, command)
        self.env(GITHUB_ACTIONS="")
        for command in ("publish", "withdraw"):
            self.refused(snapshots.main, command)
        self.assertEqual(self.public.objects, self.before)

    def test_publication_guard_reads_each_release_once(self):
        before = r2_sync._snapshot_watermark(self.public, "public")
        snapshots.main("publish")
        snapshots.main("withdraw")
        self.assertEqual(r2_sync._snapshot_watermark(self.public, "public"), before)
        self.assertEqual(len(before[1]), 3)

    def test_workflow(self):
        text = (production.ROOT / ".github/workflows/correct_snapshots.yml").read_text()
        self.assertNotIn("schedule:", text)
        self.assertIn("default: check", text)
        self.assertIn("group: aps-gazette-production", text)
        self.assertEqual(re.search(r"options: \[(.*)\]", text)[1], "check, publish, withdraw")


if __name__ == "__main__":
    unittest.main()
