"""Local POSIX selected snapshot publication with only synthetic JSONL fixtures."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

TABLES = ("bronze", "quarantine", "heard_at", "positions")
SCHEMAS = {name: ["source_snapshot", "schema_version", "source_row_key"] for name in TABLES}
SOURCE = "a" * 64
COUNTS = {"bronze": 2, "quarantine": 1, "heard_at": 2, "positions": 1}


def encoded(obj):
    return (json.dumps(obj, sort_keys=True, separators=(",", ":")) + "\n").encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def prepare(path, source=SOURCE, counts=None, *, tamper=None):
    counts = COUNTS if counts is None else counts
    path.mkdir()
    table_hashes = {}
    for table in TABLES:
        directory = path / table
        directory.mkdir()
        payload = b"".join(encoded({"source_snapshot": source, "schema_version": "v1",
                                    "source_row_key": f"{table}-{i}"})
                           for i in range(counts[table]))
        (directory / "rows.jsonl").write_bytes(payload)
        manifest = encoded({"table": table, "source_snapshot": source,
                            "schema_version": "v1", "row_count": counts[table],
                            "columns": SCHEMAS[table], "files": {"rows.jsonl": digest(payload)}})
        (directory / "manifest.json").write_bytes(manifest)
        table_hashes[table] = digest(manifest)
    top = encoded({"source_snapshot": source, "schema_version": "v1",
                   "counts": counts, "tables": table_hashes})
    (path / "manifest.json").write_bytes(top)
    (path / ".ready").write_text(digest(top) + "\n")
    if tamper:
        tamper(path)
    return path


class PublicationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.prepared = prepare(self.root / "prepared")
        self.out = self.root / "lake"

    def publish(self, prepared=None, generation="gen-1", source=SOURCE, counts=None):
        from ghost_ships.lake.publication import publish_snapshot
        return publish_snapshot(prepared or self.prepared, self.out, generation,
                                source_snapshot=source, expected_counts=counts or COUNTS,
                                expected_schema_version="v1", expected_schemas=SCHEMAS)

    def test_publication_verifies_all_four_tables_and_exposes_selected_generation(self):
        from ghost_ships.lake.publication import read_selected
        selected = self.publish()
        self.assertEqual(selected["generation"], "gen-1")
        self.assertEqual(selected, read_selected(self.out))
        generation = self.out / "generations" / "gen-1"
        self.assertEqual((generation / "bronze" / "rows.jsonl").read_bytes(),
                         (self.prepared / "bronze" / "rows.jsonl").read_bytes())
        self.assertEqual(json.loads((generation / "manifest.json").read_text())["counts"], COUNTS)

    def test_missing_ready_marker_fails_before_any_publication(self):
        (self.prepared / ".ready").unlink()
        with self.assertRaisesRegex(ValueError, "ready|regular"):
            self.publish()
        self.assertFalse(self.out.exists())

    def test_tampered_table_file_hash_fails_before_any_publication(self):
        (self.prepared / "positions" / "rows.jsonl").write_bytes(b"tampered\n")
        with self.assertRaises(ValueError):
            self.publish()
        self.assertFalse(self.out.exists())

    def test_wrong_independent_counts_and_schema_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "count|manifest"):
            self.publish(counts={**COUNTS, "quarantine": 0})
        from ghost_ships.lake.publication import publish_snapshot
        with self.assertRaisesRegex(ValueError, "schema|manifest"):
            publish_snapshot(self.prepared, self.out, "gen-1", source_snapshot=SOURCE,
                             expected_counts=COUNTS, expected_schema_version="v2",
                             expected_schemas=SCHEMAS)
        self.assertFalse(self.out.exists())

    def test_rerun_is_idempotent_and_preserves_generation_bytes(self):
        first = self.publish()
        payload = self.out / "generations" / "gen-1" / "bronze" / "rows.jsonl"
        stat = payload.stat()
        selected_stat = (self.out / "selected.json").stat()
        self.assertEqual(self.publish(), first)
        self.assertEqual(payload.stat().st_ino, stat.st_ino)
        self.assertEqual((self.out / "selected.json").stat().st_ino, selected_stat.st_ino)

    def test_conflicting_generation_does_not_replace_or_select(self):
        first = self.publish()
        different = prepare(self.root / "different", "b" * 64)
        with self.assertRaises(ValueError):
            self.publish(different, source="b" * 64)
        from ghost_ships.lake.publication import read_selected
        self.assertEqual(read_selected(self.out), first)

    def test_existing_empty_generation_is_not_overwritten(self):
        dest = self.out / "generations" / "gen-1"
        dest.mkdir(parents=True)
        with self.assertRaises(ValueError):
            self.publish()
        self.assertEqual(list(dest.iterdir()), [])
        self.assertFalse((self.out / "selected.json").exists())

    def test_crash_points_leave_old_selected_or_publish_new_then_rerun(self):
        from ghost_ships.lake import publication
        old = self.publish()
        newer = prepare(self.root / "newer", "b" * 64)
        for checkpoint in ("before_generation", "after_generation_mkdir",
                           "after_generation_ready", "before_pointer",
                           "after_pointer_replace", "after_pointer_fsync"):
            generation = "gen-" + checkpoint
            with self.subTest(checkpoint=checkpoint):
                with patch.object(publication, "_checkpoint",
                                  side_effect=lambda name: (_ for _ in ()).throw(RuntimeError(name))
                                  if name == checkpoint else None):
                    with self.assertRaisesRegex(RuntimeError, checkpoint):
                        self.publish(newer, generation, source="b" * 64)
                selected = publication.read_selected(self.out)
                if checkpoint.startswith("after_pointer"):
                    self.assertEqual(selected["generation"], generation)
                    self.assertEqual(self.publish(newer, generation, source="b" * 64), selected)
                else:
                    self.assertEqual(selected, old)
                    if checkpoint == "after_generation_mkdir":
                        with self.assertRaises(ValueError):
                            self.publish(newer, generation, source="b" * 64)
                    else:
                        selected = self.publish(newer, generation, source="b" * 64)
                        self.assertEqual(selected["generation"], generation)
                old = publication.read_selected(self.out)

    def test_crash_during_pointer_replace_preserves_old_and_reruns(self):
        from ghost_ships.lake import publication
        old = self.publish()
        newer = prepare(self.root / "newer", "b" * 64)
        with patch.object(publication.os, "replace", side_effect=OSError("crash before commit")):
            with self.assertRaisesRegex(OSError, "crash before commit"):
                self.publish(newer, "gen-2", source="b" * 64)
        self.assertEqual(publication.read_selected(self.out), old)
        self.assertEqual(self.publish(newer, "gen-2", source="b" * 64)["generation"], "gen-2")

    def test_selected_reader_rejects_tampered_published_bytes(self):
        from ghost_ships.lake.publication import read_selected
        self.publish()
        path = self.out / "generations" / "gen-1" / "quarantine" / "rows.jsonl"
        path.write_bytes(b"tamper\n")
        with self.assertRaises(ValueError):
            read_selected(self.out)
        with self.assertRaises(ValueError):
            self.publish()

    def test_linked_prepared_or_output_root_is_rejected(self):
        from ghost_ships.lake.publication import publish_snapshot
        alias = self.root / "prepared-alias"
        alias.symlink_to(self.prepared, target_is_directory=True)
        kwargs = dict(source_snapshot=SOURCE, expected_counts=COUNTS,
                      expected_schema_version="v1", expected_schemas=SCHEMAS)
        with self.assertRaisesRegex(ValueError, "linked|symlink"):
            publish_snapshot(alias, self.out, "gen-1", **kwargs)
        self.out.mkdir()
        linked_output = self.root / "output-alias"
        linked_output.symlink_to(self.out, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "linked|symlink"):
            publish_snapshot(self.prepared, linked_output, "gen-1", **kwargs)

    def test_resealed_wrong_row_schema_fails_independent_schema_check(self):
        table = self.prepared / "bronze"
        rows = table / "rows.jsonl"
        changed = b"".join(encoded({"source_snapshot": SOURCE, "schema_version": "v1",
                                     "unexpected": "x"}) for _ in range(2))
        rows.write_bytes(changed)
        table_manifest = json.loads((table / "manifest.json").read_text())
        table_manifest["files"]["rows.jsonl"] = digest(changed)
        table_bytes = encoded(table_manifest)
        (table / "manifest.json").write_bytes(table_bytes)
        top = json.loads((self.prepared / "manifest.json").read_text())
        top["tables"]["bronze"] = digest(table_bytes)
        top_bytes = encoded(top)
        (self.prepared / "manifest.json").write_bytes(top_bytes)
        (self.prepared / ".ready").write_text(digest(top_bytes) + "\n")
        with self.assertRaisesRegex(ValueError, "row schema"):
            self.publish()
        self.assertFalse(self.out.exists())

    def test_failed_copy_preserves_prepared_and_unready_destination(self):
        from ghost_ships.lake import publication
        original = publication._copy_file
        def fail_on_manifest(source, target):
            if target.name == "manifest.json" and target.parent.name == "gen-1":
                raise OSError("injected copy interruption")
            return original(source, target)
        with patch.object(publication, "_copy_file", side_effect=fail_on_manifest):
            with self.assertRaisesRegex(OSError, "copy interruption"):
                self.publish()
        dest = self.out / "generations" / "gen-1"
        self.assertTrue((self.prepared / ".ready").exists())
        self.assertFalse((dest / ".ready").exists())
        self.assertIsNone(publication.read_selected(self.out))
        with self.assertRaises(ValueError):
            self.publish()

    def test_pointer_with_escaping_generation_fails_closed(self):
        from ghost_ships.lake.publication import read_selected
        self.publish()
        pointer = self.out / "selected.json"
        selected = json.loads(pointer.read_text())
        selected["generation"] = "../other"
        pointer.write_bytes(encoded(selected))
        with self.assertRaises(ValueError):
            read_selected(self.out)
        with self.assertRaises(ValueError):
            self.publish()

    def test_source_snapshot_mismatch_and_invalid_generation_do_not_write(self):
        with self.assertRaises(ValueError):
            self.publish(source="b" * 64)
        with self.assertRaises(ValueError):
            self.publish(generation="../escape")
        self.assertFalse(self.out.exists())

    def test_resealed_boolean_count_is_not_accepted_as_integer(self):
        counts = {**COUNTS, "positions": True}
        table = self.prepared / "positions" / "manifest.json"
        table_json = json.loads(table.read_text())
        table_json["row_count"] = True
        new_table = encoded(table_json)
        table.write_bytes(new_table)
        top_file = self.prepared / "manifest.json"
        top = json.loads(top_file.read_text())
        top["counts"] = counts
        top["tables"]["positions"] = digest(new_table)
        top_bytes = encoded(top)
        top_file.write_bytes(top_bytes)
        (self.prepared / ".ready").write_text(digest(top_bytes) + "\n")
        with self.assertRaisesRegex(ValueError, "count|manifest"):
            self.publish()
        self.assertFalse(self.out.exists())


if __name__ == "__main__":
    unittest.main()
