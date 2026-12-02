from __future__ import annotations

import os
from pathlib import Path

import yaml

DEFAULT_PATH = Path(__file__).resolve().parent.parent / "config" / "policy.yaml"


def load_policy(path: str | os.PathLike | None = None) -> dict:
    path = Path(path or os.environ.get("AUTOHEAL_POLICY", DEFAULT_PATH))
    with open(path, encoding="utf-8") as f:
        policy = yaml.safe_load(f)
    if "runbooks" not in policy or "guardrails" not in policy:
        raise ValueError(f"{path}: policy needs 'runbooks' and 'guardrails'")
    return policy
