# AGENT_RULES.md — hard boundaries

These are **stop** rules, not preferences. If a task appears to require crossing one, stop and
ask the product owner (@shaahid-ahmed) in the issue. Breaking one of these can cost the team
academic credit or publish a false accusation about a real vessel.

## 1. Never fabricate a result

- Never write a number, label, count, precision figure, latency, speedup or event into docs,
  code, the report or a PR unless a command you actually ran produced it.
- Never present synthetic, placeholder or "illustrative" output as if it were measured.
- Never make a stub print or return success. Unimplemented paths exit nonzero.
- If a run failed, was blocked, or produced nothing, say exactly that.

## 2. Never overstate what the data can show

- No claim of intent, illegality, smuggling, sanctions evasion or wrongdoing about any vessel,
  MMSI, operator or flag — in code, docs, slides, commit messages or the repo description.
- A gap is a gap. Proximity is proximity. An identity conflict is a conflict.
- Peer reports prove reception **for those peers**, never for the silent vessel.
- Absence in Global Fishing Watch is not a negative label; disagreement is not a false positive.
- Never draw or imply a vessel's path through a gap. The missing track is unobserved.

## 3. Never destroy evidence or state

- `data/raw/` is immutable: no edits, no overwrites, no deletes, no `-f` uploads over it.
- Never delete streaming checkpoints, published gold snapshots, run manifests or quarantine
  records as part of "cleanup".
- Never make position QC drop a report that still proves the vessel was heard.
- Never blind-append to gold. Publication is staged, validated, then atomically pointed at.
- Never rewrite published history: no `git push --force` to `main`, ever.
- `main` requires a PR, one approving review, up-to-date passing `stdlib-tests`, and resolved
  conversations. GitHub enforces this for administrators too. No direct pushes, no deletion,
  no bypass, and no weakening branch protection to merge. Stale approvals require renewal.
  Live settings were read-back verified; evidence is docs/main_branch_protection.json.

## 4. Never tune on the evaluation set

- Thresholds and scores are frozen before the holdout is opened (GS-10).
- Never fit weights or thresholds on Global Fishing Watch events and then call GFW an
  independent check.
- Never expand, re-sample or cherry-pick a review sample to make a result look better.
- A combined score is an uncalibrated review priority, never a probability of wrongdoing.

## 5. Never commit data or secrets

- No AIS files, reference datasets, API responses, tokens, `.env` files or credentials.
- No third-party data redistribution; record licence and attribution instead.
- Secrets come from the process environment only (`GFW_TOKEN`, `MONGO_URI`). Never hardcode,
  never echo, never paste into an issue, PR or commit message.

## 6. Never leave the plan, agent docs or issues out of date

- `docs/tasks.json` is the single source of truth; the board, `PLAN.md`, `AGENTS.md` and the
  GitHub issues must agree with it **in the same PR** as any change — never "later".
- Never close, finish or block work without correcting every document that still claims the
  old state. A stale plan sentence is treated as a false claim, under rule 1.
- Never hand-edit the board table away from `docs/tasks.json`; re-render it and run
  `make sync-check` before pushing.
- Never ship a milestone without its UI rung from `docs/ui_plan.md`.
- Every PR must include a relevant README.md content update in the same PR, even for docs,
  configuration, test or dependency changes. No missing/empty/whitespace-only updates; the
  required `stdlib-tests` job includes the merge-base README gate. Review the actual status,
  usage and limitations for accuracy. Do not bypass or remove this gate to land a PR.

## 7. Never silently change scope or contracts

- The deliverable is the complete published 2024 release. Reducing it needs explicit team and
  instructor approval recorded in the issue; partial coverage is reported as partial.
- Event schema, config keys and lake layout are contracts: changing one requires updating the
  docs and the affected lanes' owners in the same PR.
- Never remove a required rubric component (GS-16) to save time without PO sign-off.

## 8. Never act outside the repository's blast radius

- No pushing to other people's branches, no force-pushing over a teammate's work, no closing
  or reassigning issues you were not asked to touch.
- No cluster jobs that consume shared quota beyond what the issue authorises; no bulk download
  of the full year before the capacity gate (GS-13) passes.
- No public hosting of a live detection service, and no exposing Kafka/Mongo beyond localhost. A static results demo from the deployed site (precomputed Parquet/gold artifacts + UI) is allowed — it is not a live feed.
- Do not install or add a dependency without recording it in `requirements.txt` plus the
  reason in the PR.

## 9. When uncertain

Stop. Write what you know, what you tried, what blocked you, and the decision you need — in
the issue. A half-finished task with an honest note is worth more than a confident wrong one.
