#!/usr/bin/env bash
# Bounded, verified whole-file retries; HTTP Range resume is not implemented.
# No default download: pass --plan, --fetch, or --reconcile with explicit dates.
# --sample remains a fail-closed stub until GS-05 lake contracts land.
set -euo pipefail
if [ "${1:-}" = "--sample" ]; then
  printf '%s\n' 'Not implemented (GS-02 --sample): use python3 scripts/ingest.py --plan/--fetch/--reconcile/verify for the bounded pilot' >&2
  exit 2
fi
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec "${PYTHON:-python3}" "${SCRIPT_DIR}/ingest.py" "$@"
