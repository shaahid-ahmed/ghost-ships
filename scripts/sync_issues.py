#!/usr/bin/env python3
"""Sync GitHub issues from docs/tasks.json — the single source of truth.

`docs/tasks.json` (and the board/PLAN rendered from it) define the work. This script makes
the issue tracker match: it creates missing issues, updates drifted titles/bodies/labels, and
*reports* extra issues without closing them. Nothing here invents work or silently removes it.

    python3 scripts/sync_issues.py              # dry run: print the diff, change nothing
    python3 scripts/sync_issues.py --apply      # create/update issues (needs: gh auth login)

Assignees: lane owners (all contributors now have access; Vaishnavi invite pending falls back to PO).
"""
from __future__ import annotations

import argparse
import json
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
TASKS = ROOT / "docs/tasks.json"
REPO = "shaahid-ahmed/ghost-ships"
OWNER_HANDLE = "shaahid-ahmed"

ASSIGNEES = {
    "T1": "AleenaBoscoK",  # Aleena — Q1 gaps
    "T2": "vidnyu",        # Vidyarth — Q2 meetings + UI
    "T3": "vrathod07",     # Vaishnavi — Q3 identities (invite pending; fallback to PO)
    "T4": OWNER_HANDLE,    # Shaahid — integration + cross-cutting
    "T5": "seshxnk14",     # Seshank — Q5 trust + scale
}
LANE_OWNERS = ASSIGNEES  # single source of lane ownership; see AGENTS.md
LABELS = {
    "task": "0366d6",
    "role:T1": "1d76db", "role:T2": "0e8a16", "role:T3": "5319e7",
    "role:T4": "b60205", "role:T5": "fbca04",
    "blocked-by-dependency": "d93f0b",
}


def gh(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["gh", *args], capture_output=True, text=True, check=check)


def body_for(task: dict, tasks_by_id: dict) -> str:
    deps = task["depends_on"]
    dep_text = ", ".join(f"`{d}` {tasks_by_id[d]['title']}" for d in deps) if deps else "none"
    return f"""**Source of truth:** [`docs/tasks.json`](../blob/main/docs/tasks.json) → `{task['id']}`.
Edit the task there (and the board/PLAN it renders into) in the *same* PR as the work; then
run `make sync-check` so this issue stops drifting.

## Status
`{task['status']}` — evidence and remaining gates: `docs/implementation_progress.md`.

## Goal
{task['title']}

## Acceptance evidence (do not soften)
{task['acceptance']}

## Depends on
{dep_text}

## Boundaries
Read [`AGENT_RULES.md`](../blob/main/AGENT_RULES.md) and [`AGENTS.md`](../blob/main/AGENTS.md).
No fabricated results, no intent claims about any vessel, no tuning on the holdout, no data or
secrets committed, no force-push to `main`. "BLOCKED" with a reason is an acceptable update.

## Owner
Lane `{task['owner_role']}`. Assignment is provisional until kickoff (GS-00); the product
owner (@{OWNER_HANDLE}) reassigns.

<!-- managed-by: scripts/sync_issues.py -->"""


def desired(tasks: list[dict]) -> dict[str, dict]:
    by_id = {t["id"]: t for t in tasks}
    out = {}
    for t in tasks:
        out[t["id"]] = {
            "title": f"{t['id']} — {t['title']}",
            "body": body_for(t, by_id),
            "labels": ["task", f"role:{t['owner_role']}"] + (
                ["blocked-by-dependency"] if t["depends_on"] else []),
            "assignee": ASSIGNEES.get(t["owner_role"], OWNER_HANDLE),
            "state": "CLOSED" if t["status"] == "completed" else "OPEN",
        }
    return out


def remote_issues() -> list[dict] | None:
    if not shutil.which("gh"):
        return None
    probe = gh("auth", "status", check=False)
    if probe.returncode != 0:
        return None
    res = gh("issue", "list", "--repo", REPO, "--state", "all", "--limit", "300",
             "--json", "number,title,body,labels,assignees,state", check=False)
    if res.returncode != 0:
        print(f"warn: could not list issues: {res.stderr.strip()}", file=sys.stderr)
        return None
    return json.loads(res.stdout or "[]")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--apply", action="store_true", help="write changes to GitHub")
    ap.add_argument("--reassign", action="store_true",
                    help="also reconcile assignees to ASSIGNEES (the product owner normally "
                         "owns assignment, so drift is only reported unless this is set)")
    args = ap.parse_args(argv)

    tasks = json.loads(TASKS.read_text())
    want = desired(tasks)
    have = remote_issues()

    if have is None:
        print(f"Remote unavailable (gh missing or not authenticated). "
              f"Would manage {len(want)} issues from {TASKS.relative_to(ROOT)}:")
        for gs, spec in want.items():
            print(f"  + {spec['title']}  ->  @{spec['assignee']}  {spec['labels']}")
        print("\nRun `gh auth login` then re-run with --apply.")
        return 0 if not args.apply else 2

    by_key = {}
    for issue in have:
        key = issue["title"].split(" — ")[0].strip()
        by_key.setdefault(key, issue)

    creates, updates, extras = [], [], []
    for gs, spec in want.items():
        issue = by_key.get(gs)
        if issue is None:
            creates.append((gs, spec))
            continue
        drift = []
        if issue["title"] != spec["title"]:
            drift.append("title")
        if (issue.get("body") or "").strip() != spec["body"].strip():
            drift.append("body")
        managed_labels = {"task", "blocked-by-dependency"} | {f"role:{r}" for r in ["T1","T2","T3","T4","T5"]}
        if ({l["name"] for l in issue["labels"]} & managed_labels) != set(spec["labels"]):
            drift.append("labels")
        current = {a["login"] for a in issue.get("assignees", [])}
        if current != {spec["assignee"]}:
            drift.append(f"assignee({','.join(sorted(current)) or 'none'}->{spec['assignee']})")
        if issue.get("state") != spec["state"]:
            drift.append(f"state({issue.get('state')}->{spec['state']})")
        if drift:
            updates.append((gs, spec, issue, drift))
    managed = set(want)
    for issue in have:
        key = issue["title"].split(" — ")[0].strip()
        if key not in managed and "managed-by: scripts/sync_issues.py" in (issue.get("body") or ""):
            extras.append(issue)

    print(f"{len(want)} tasks | create {len(creates)} | update {len(updates)} | "
          f"unmanaged-but-marked {len(extras)}")
    for gs, spec in creates:
        print(f"  CREATE {spec['title']} -> @{spec['assignee']}")
    for gs, spec, issue, drift in updates:
        print(f"  UPDATE #{issue['number']} {gs}: {', '.join(drift)} drifted")
    for issue in extras:
        print(f"  REVIEW #{issue['number']} '{issue['title']}' is managed-marked but not in tasks.json "
              f"(not closed automatically)")

    if not args.apply:
        print("\ndry run — nothing changed. Re-run with --apply to write.")
        return 1 if (creates or updates) else 0

    for gs, spec in creates:
        cmd = ["issue", "create", "--repo", REPO, "--title", spec["title"],
               "--body", spec["body"], "--assignee", spec["assignee"]]
        for label in spec["labels"]:
            cmd += ["--label", label]
        res = gh(*cmd, check=False)
        if res.returncode == 0:
            print("created " + res.stdout.strip())
            if spec["state"] == "CLOSED":
                # gh issue create does not support --state, close immediately
                num = res.stdout.strip().split("/")[-1].split("#")[-1].strip()
                # Try to parse number from URL, fallback to list
                try:
                    n = int(num)
                except ValueError:
                    n = None
                if n is not None:
                    gh("issue", "close", str(n), "--repo", REPO, check=False)
        else:
            print(f"FAILED {gs}: {res.stderr.strip()}")
    for gs, spec, issue, drift in updates:
        cmd = ["issue", "edit", str(issue["number"]), "--repo", REPO,
               "--title", spec["title"], "--body", spec["body"]]
        for label in spec["labels"]:
            cmd += ["--add-label", label]
        # Remove only managed labels that are no longer desired; keep human-added labels
        managed = {"task", "blocked-by-dependency"} | {f"role:{r}" for r in ["T1","T2","T3","T4","T5"]}
        for label in ({l["name"] for l in issue["labels"]} - set(spec["labels"])) & managed:
            cmd += ["--remove-label", label]
        assignee_drift = [d for d in drift if d.startswith("assignee")]
        if assignee_drift and args.reassign:
            cmd += ["--add-assignee", spec["assignee"]]
            for login in {a["login"] for a in issue.get("assignees", [])} - {spec["assignee"]}:
                cmd += ["--remove-assignee", login]
        res = gh(*cmd, check=False)
        if res.returncode == 0:
            print(f"updated #{issue['number']} ({', '.join(drift)})")
        else:
            print(f"FAILED #{issue['number']}: {res.stderr.strip()}")
        if assignee_drift and not args.reassign:
            print(f"  note: assignee left as-is; re-run with --reassign to apply {spec['assignee']}")
            continue
        if assignee_drift and args.reassign:
            # A pending invitee cannot hold an assignment: `gh` exits 0 and the assignee is
            # silently dropped. Never leave an issue unowned — fall back to the product owner.
            check = gh("issue", "view", str(issue["number"]), "--repo", REPO,
                       "--json", "assignees", check=False)
            landed = set()
            if check.returncode == 0:
                landed = {a["login"] for a in json.loads(check.stdout)["assignees"]}
            if spec["assignee"] not in landed:
                gh("issue", "edit", str(issue["number"]), "--repo", REPO,
                   "--add-assignee", OWNER_HANDLE, check=False)
                print(f"  warn: @{spec['assignee']} could not be assigned (invite probably "
                      f"still pending); #{issue['number']} left with @{OWNER_HANDLE}")
        # Handle open/closed state to match task status
        if f"state({issue.get('state')}->{spec['state']})" in drift:
            if spec["state"] == "CLOSED":
                cres = gh("issue", "close", str(issue["number"]), "--repo", REPO, check=False)
                print(f"  closed #{issue['number']} (task {gs} completed)" if cres.returncode == 0 else f"  FAILED close #{issue['number']}: {cres.stderr.strip()}")
            else:
                cres = gh("issue", "reopen", str(issue["number"]), "--repo", REPO, check=False)
                print(f"  reopened #{issue['number']} (task {gs} now {spec['state']})" if cres.returncode == 0 else f"  FAILED reopen #{issue['number']}: {cres.stderr.strip()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
