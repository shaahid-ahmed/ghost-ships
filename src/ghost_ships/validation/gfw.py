"""GFW access contract; the old proximity-only matcher was scientifically invalid.

Implementation is GS-10: versioned comparable population, time-valid identity
mapping, interval overlap, one-to-one assignment, and separate denominators.
Agreement with algorithmic events must not be called precision or ground truth.
"""
from __future__ import annotations

import os


def gfw_token() -> str | None:
    """Read the process environment only; this does not load a .env file."""
    return os.environ.get("GFW_TOKEN")


def agreement(ours: list[dict], gfw: list[dict], **options) -> dict:
    """Fail closed until the identity-aware evaluation contract is implemented."""
    raise NotImplementedError(
        "GS-10: implement identity-first, interval-aware, one-to-one GFW matching; "
        "proximity alone cannot establish agreement. See PLAN.md section 7."
    )
