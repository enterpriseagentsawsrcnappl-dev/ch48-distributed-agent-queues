"""Demo data: synthetic principals and synthetic claim notes. No real claims or personal data."""

from __future__ import annotations

from typing import Any

from app.store import Store

PRINCIPALS = [
    {"id": "ops-01", "role": "ops_lead", "name": "Synthetic operations lead"},
    {"id": "handler-01", "role": "claims_handler", "name": "Synthetic claims handler"},
    {"id": "platform-01", "role": "platform", "name": "Synthetic platform engineer"},
]

NOTE_TEMPLATES = [
    "Windscreen damaged by hail on the motorway. Photos attached. Contact claimant at tester{n}@example.com.",
    "Water damage in kitchen after a burst pipe. Plumber invoice pending. Call 555-010-{n:04d}.",
    "Car collision at a junction, third party admits fault. Police reference synthetic-{n}.",
    "Stolen bicycle from a garage. Receipt not yet provided. Customer asks for status update.",
]


def synthetic_claims(count: int) -> list[dict[str, Any]]:
    """Deterministic synthetic claims. Every 10th fails once; every 97th keeps failing (dead-letter)."""
    claims = []
    for i in range(1, count + 1):
        claims.append({
            "claim_id": f"CLM-{i:06d}",
            "notes": NOTE_TEMPLATES[i % len(NOTE_TEMPLATES)].format(n=i),
            "fail_times": 6 if i % 97 == 0 else (1 if i % 10 == 0 else 0),
        })
    return claims


def seed(store: Store) -> None:
    if store.list("principal"):
        return
    for principal in PRINCIPALS:
        store.put("principal", principal)
