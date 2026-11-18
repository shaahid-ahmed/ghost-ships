"""Structural checks for the plan artifacts, not scientific validation."""
from copy import deepcopy
from datetime import date, timedelta
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]


def validate_tasks(tasks):
    ids = [row["id"] for row in tasks]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate task ID")
    graph = {row["id"]: row["depends_on"] for row in tasks}
    for row in tasks:
        if not re.fullmatch(r"GS-\d{2}", row["id"]):
            raise ValueError("malformed task ID")
        if row["owner_role"] not in {"T1", "T2", "T3", "T4", "T5"} or not row["acceptance"].strip():
            raise ValueError("missing owner or acceptance")
        if any(dep not in graph for dep in row["depends_on"]):
            raise ValueError("unknown dependency")
    done, visiting = set(), set()
    def visit(node):
        if node in visiting:
            raise ValueError("dependency cycle")
        if node in done:
            return
        visiting.add(node)
        for dep in graph[node]:
            visit(dep)
        visiting.remove(node)
        done.add(node)
    for node in graph:
        visit(node)


class TestPlanContracts(unittest.TestCase):
    def setUp(self):
        self.tasks = json.loads((ROOT / "docs/tasks.json").read_text())

    def test_task_graph_and_acceptance_criteria(self):
        validate_tasks(self.tasks)

    def test_checker_rejects_duplicate_id(self):
        changed = deepcopy(self.tasks)
        changed.append(deepcopy(changed[0]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate_tasks(changed)

    def test_checker_rejects_unknown_dependency(self):
        changed = deepcopy(self.tasks)
        changed[0]["depends_on"] = ["GS-99"]
        with self.assertRaisesRegex(ValueError, "unknown dependency"):
            validate_tasks(changed)

    def test_checker_rejects_dependency_cycle(self):
        changed = deepcopy(self.tasks)
        changed[0]["depends_on"] = [changed[-1]["id"]]
        with self.assertRaisesRegex(ValueError, "cycle"):
            validate_tasks(changed)

    def test_checker_rejects_ownerless_task(self):
        changed = deepcopy(self.tasks)
        changed[0]["owner_role"] = ""
        with self.assertRaisesRegex(ValueError, "owner"):
            validate_tasks(changed)

    def test_all_local_markdown_links_resolve(self):
        docs = [ROOT / "PLAN.md", ROOT / "README.md", ROOT / "data/README.md"]
        docs += list((ROOT / "docs").glob("*.md"))
        for doc in docs:
            for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", doc.read_text()):
                if "://" in target or target.startswith("#"):
                    continue
                with self.subTest(doc=doc.name, target=target):
                    self.assertTrue((doc.parent / target.split("#")[0]).exists())

    def test_source_listing_has_every_2024_date_once(self):
        snapshot = json.loads((ROOT / "docs/noaa_listing_snapshot.json").read_text())
        start, stop = date(2024, 1, 1), date(2025, 1, 1)
        expected = {f"ais-{start + timedelta(days=i)}.csv.zst" for i in range((stop - start).days)}
        self.assertEqual(snapshot["count"], len(expected))
        self.assertEqual(len(snapshot["files"]), len(expected))
        self.assertEqual(set(snapshot["files"]), expected)

    def test_board_references_have_real_tasks(self):
        valid = {row["id"] for row in self.tasks}
        paths = [ROOT / "PLAN.md", ROOT / "README.md"] + list((ROOT / "docs").glob("*.md"))
        paths += list((ROOT / "src").rglob("*.py")) + list((ROOT / "jobs").glob("*.py"))
        for path in paths:
            for task in re.findall(r"\bGS-\d{2}\b", path.read_text()):
                with self.subTest(path=str(path), task=task):
                    self.assertIn(task, valid)

    def test_repo_counts_in_plan_match_recorded_snapshot(self):
        plan = (ROOT / "PLAN.md").read_text()
        snapshot = json.loads((ROOT / "docs/repo_snapshot.json").read_text())
        self.assertEqual(len({row["repo"] for row in snapshot}), len(snapshot))
        for row in snapshot:
            with self.subTest(repo=row["repo"]):
                self.assertIn(f'| {row["repo"]} | {row["stars"]:,} | {row["license_spdx"]} |', plan)

    def test_config_has_no_legacy_per_layer_paths(self):
        config = (ROOT / "configs/config.yaml").read_text()
        for stale in ("raw_dir:", "bronze_dir:", "silver_dir:", "gold_dir:", "checkpoint:"):
            self.assertNotIn(stale, config)
        self.assertIn("data_root:", config)

    def test_promotion_gates_are_explicitly_unset(self):
        config = (ROOT / "configs/config.yaml").read_text()
        self.assertIn("promotion_min_adjudicable: null", config)
        self.assertIn("promotion_max_interval_width: null", config)

    def test_required_safeguards_in_design_config(self):
        config = (ROOT / "configs/config.yaml").read_text()
        for required in ['partition_cols: ["date"]', 'expected_source_days: 366',
                         'identity_churn_enabled: false', 'composite_enabled: false',
                         'coverage_missing_policy: unknown', 'score_missing_policy: unknown',
                         'match_participants: exact_unordered', 'match_assignment: one_to_one',
                         'empty_overlap_policy: not_applicable']:
            self.assertIn(required, config)
