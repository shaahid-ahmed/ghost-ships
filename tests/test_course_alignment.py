"""Structural checks on the grading-facing alignment doc."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
QUESTIONS = ("Q1", "Q2", "Q3", "Q4", "Q5")
REQUIRED_SECTIONS = ("## 2.", "## 3.", "## 5.", "## 6.", "## 7.")


def validate_alignment(text, valid_tasks):
    for section in REQUIRED_SECTIONS:
        if section not in text:
            raise ValueError(f"missing section {section}")
    rows = {}
    for line in text.splitlines():
        m = re.match(r"\|\s*(Q[1-5])\s*\|", line)
        if m:
            rows[m.group(1)] = line
    missing = [q for q in QUESTIONS if q not in rows]
    if missing:
        raise ValueError(f"no owner row for {missing}")
    for q, line in rows.items():
        tasks = re.findall(r"GS-\d{2}", line)
        if not tasks:
            raise ValueError(f"{q} has no gate task")
        unknown = [t for t in tasks if t not in valid_tasks]
        if unknown:
            raise ValueError(f"{q} references unknown task {unknown}")
        if "T1" not in line and "T2" not in line and "T3" not in line \
                and "T4" not in line and "T5" not in line:
            raise ValueError(f"{q} has no owner role")
    return rows


class TestCourseAlignment(unittest.TestCase):
    def setUp(self):
        self.text = (ROOT / "docs/course_alignment.md").read_text()
        self.valid = {row["id"] for row in json.loads((ROOT / "docs/tasks.json").read_text())}

    def test_every_proposal_question_has_owner_and_gate(self):
        self.assertEqual(set(validate_alignment(self.text, self.valid)), set(QUESTIONS))

    def test_checker_rejects_dropped_question(self):
        mutated = "\n".join(l for l in self.text.splitlines() if not l.startswith("| Q3 |"))
        with self.assertRaisesRegex(ValueError, "no owner row"):
            validate_alignment(mutated, self.valid)

    def test_checker_rejects_unknown_gate_task(self):
        mutated = self.text.replace("| GS-06 | 5.1 |", "| GS-99 | 5.1 |")
        with self.assertRaisesRegex(ValueError, "unknown task"):
            validate_alignment(mutated, self.valid)

    def test_checker_rejects_missing_section(self):
        mutated = self.text.replace("## 7.", "## seven")
        with self.assertRaisesRegex(ValueError, "missing section"):
            validate_alignment(mutated, self.valid)

    def test_rubric_inputs_record_gs16_confirmation(self):
        self.assertIn("**confirmed: 35% of final course grade**", self.text)
        self.assertGreaterEqual(self.text.count("**not specified by instructor (asked 2026-12-14)**"), 2)
        self.assertIn("GS-16", self.text)

    def test_every_course_technology_row_has_a_fallback(self):
        rows = [l for l in self.text.splitlines()
                if l.startswith("| ") and l.count("|") == 5 and "Minimal provable demo" not in l]
        tech = [l for l in rows if "Spark DataFrames" in l or "Bloom filter" in l
                or "MongoDB (HW4" in l or "Hadoop MapReduce" in l]
        self.assertEqual(len(tech), 4)
        for line in tech:
            self.assertTrue(line.strip().rstrip("|").split("|")[-1].strip())
