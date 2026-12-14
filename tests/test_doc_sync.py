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


def board_status_sets(markdown):
    """Task ids per status from the board's prose line, e.g.
    'Status (from `tasks.json`): **GS-00 and GS-12 completed; GS-09 in progress; remaining tasks planned**.'"""
    line = next((l for l in markdown.splitlines() if l.startswith("Status (from `tasks.json`):")), None)
    if line is None:
        raise ValueError("board has no 'Status (from `tasks.json`):' line")
    body = re.search(r"\*\*(.+)\*\*", line)
    if body is None:
        raise ValueError("board status line is not in the expected bold form")
    found = {}
    for clause in body.group(1).split(";"):
        clause = clause.strip()
        for status, word in (("completed", "completed"), ("in_progress", "in progress"),
                             ("planned", "planned"), ("blocked", "blocked")):
            if clause.endswith(word):
                found[status] = set(re.findall(r"GS-\d{2}", clause))
                if clause.startswith("remaining tasks"):
                    found[status] = None  # "remaining tasks planned": everything not listed
    return found


def check_board_status_line(tasks, markdown):
    """The prose status line must say exactly what tasks.json says (#89 review)."""
    found = board_status_sets(markdown)
    by_status = {}
    for t in tasks:
        by_status.setdefault(t["status"], set()).add(t["id"])
    listed = set().union(*(v for v in found.values() if v))
    for status, ids in by_status.items():
        got = found.get(status)
        if got is None and status in found:  # "remaining tasks <status>"
            got = {t["id"] for t in tasks} - listed
        if got != ids:
            raise ValueError(f"board status line says {status}={sorted(got or [])}, "
                             f"tasks.json says {sorted(ids)}")
    extra = set(found) - set(by_status)
    if any(found[s] for s in extra):
        raise ValueError(f"board status line lists statuses tasks.json does not use: {sorted(extra)}")
    return True


class TestDocSync(unittest.TestCase):
    def setUp(self):
        self.tasks = json.loads((ROOT / "docs/tasks.json").read_text())
        self.board = (ROOT / "docs/execution_board.md").read_text()
        self.plan = (ROOT / "PLAN.md").read_text()

    def test_board_is_a_faithful_render_of_tasks(self):
        self.assertEqual(check_board_matches_tasks(self.tasks, self.board), len(self.tasks))

    def test_board_status_line_says_what_tasks_json_says(self):
        self.assertTrue(check_board_status_line(self.tasks, self.board))

    def test_status_line_checker_catches_a_stale_status(self):
        done = next(t["id"] for t in self.tasks if t["status"] == "completed")
        stale = [dict(t, status="in_progress") if t["id"] == done else t for t in self.tasks]
        with self.assertRaisesRegex(ValueError, "board status line says"):
            check_board_status_line(stale, self.board)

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
