"""A fail-closed gate for manual compute phases; read two local JSON snapshots on stdin."""
from __future__ import annotations

import argparse
import json
import sys

TERMINAL = {"COMPLETED", "FAILED", "SUBMISSION_FAILED", "FAILED_SUBMISSION"}
SMOKE = {"stream-bronze-sink", "stream-kpi-minute"}


def check(phase: str, apps: list[dict], pods: list[dict]) -> None:
    states = {x["metadata"]["name"]: x.get("status", {}).get("applicationState", {}).get("state") for x in apps}
    active = {k: v for k, v in states.items() if v not in TERMINAL}
    busy = []
    for pod in pods:
        meta = pod["metadata"]
        labels = meta.get("labels", {})
        role = labels.get("spark-role", labels.get("sparkoperator.k8s.io/role"))
        if role and (meta.get("deletionTimestamp") or pod.get("status", {}).get("phase") not in {"Succeeded", "Failed"}):
            busy.append(meta["name"])
    if phase == "idle":
        if active or busy:
            raise ValueError(f"Compute chưa rảnh: SparkApplication={sorted(active)}, Spark pod={sorted(busy)}")
    else:
        expected_profile = "smoke" if phase == "replay" else "serving"
        valid = {x["metadata"]["name"] for x in apps if x["metadata"].get("labels", {}).get("profile") == expected_profile}
        if set(active) != SMOKE or any(active[name] != "RUNNING" for name in SMOKE) or not SMOKE <= valid:
            raise ValueError(
                f"Replay đòi đúng hai SparkApplication profile {expected_profile} đang RUNNING, không có batch/analytics"
            )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--phase", required=True, choices=("idle", "replay", "replay-serving"))
    args = ap.parse_args()
    raw = sys.stdin.read()
    try:
        decoder = json.JSONDecoder()
        apps, end = decoder.raw_decode(raw.lstrip())
        pods, end = decoder.raw_decode(raw.lstrip()[end:].lstrip())
        check(args.phase, apps["items"], pods["items"])
    except (KeyError, TypeError, ValueError) as exc:
        ap.error(str(exc))


if __name__ == "__main__":
    main()
