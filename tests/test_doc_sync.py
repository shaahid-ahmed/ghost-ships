"""No stale docs: board, PLAN and agent files must track docs/tasks.json."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]


def board_rows(markdown):
    rows = {}
    for line in markdown.splitlines():
        m = re.match(r"\|\s*(GS-\d{2})\s*\|(.+)\|\s*$", line)
        if m:
            cells = [c.strip() for c in m.group(2).split("|")]
            rows[m.group(1)] = {"owner_role": cells[0], "title": cells[1],
                                "depends_on": cells[2], "acceptance": cells[3]}
    return rows


def check_board_matches_tasks(tasks, markdown):
    rows = board_rows(markdown)
    want = {t["id"] for t in tasks}
    if set(rows) != want:
        raise ValueError(f"board/tasks id mismatch: only-board={sorted(set(rows)-want)} "
                         f"only-tasks={sorted(want-set(rows))}")
    for t in tasks:
        row = rows[t["id"]]
        deps = ", ".join(t["depends_on"]) or "none"
        for field, expected in (("owner_role", t["owner_role"]), ("title", t["title"]),
                                ("depends_on", deps), ("acceptance", t["acceptance"])):
            if row[field] != expected:
                raise ValueError(f"{t['id']} {field} drifted: board={row[field]!r} tasks={expected!r}")
    return len(rows)


class TestDocSync(unittest.TestCase):
    def setUp(self):
        self.tasks = json.loads((ROOT / "docs/tasks.json").read_text())
        self.board = (ROOT / "docs/execution_board.md").read_text()
        self.plan = (ROOT / "PLAN.md").read_text()

    def test_board_is_a_faithful_render_of_tasks(self):
        self.assertEqual(check_board_matches_tasks(self.tasks, self.board), len(self.tasks))

    def test_checker_catches_a_missing_board_row(self):
        mutated = "\n".join(l for l in self.board.splitlines() if not l.startswith("| GS-07 |"))
        with self.assertRaisesRegex(ValueError, "only-tasks"):
            check_board_matches_tasks(self.tasks, mutated)

    def test_checker_catches_drifted_acceptance_text(self):
        mutated = self.board.replace("| GS-14 | T1 | Execute and reconcile the full 2024 release",
                                     "| GS-14 | T1 | Execute some of 2024")
        with self.assertRaisesRegex(ValueError, "drifted"):
            check_board_matches_tasks(self.tasks, mutated)

    def test_plan_milestones_name_every_ui_rung(self):
        gates = self.plan.split("## 8.", 1)[1]
        for rung in ("U0", "U1", "U2", "U3", "U4"):
            self.assertIn(f"**{rung}**", gates, f"milestone table missing {rung}")

    def test_agent_docs_state_the_no_stale_docs_rule(self):
        agents = (ROOT / "AGENTS.md").read_text()
        rules = (ROOT / "AGENT_RULES.md").read_text()
        self.assertIn("docs/tasks.json", agents)
        self.assertIn("sync-check", agents)
        for doc in (agents, rules):
            self.assertRegex(doc, r"same PR|same commit")

    def test_every_task_owner_role_is_known(self):
        for t in self.tasks:
            self.assertIn(t["owner_role"], {"T1", "T2", "T3", "T4", "T5"})
