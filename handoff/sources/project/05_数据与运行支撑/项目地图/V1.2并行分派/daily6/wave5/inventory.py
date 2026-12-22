"""Locate completed and partial daily6 evidence using the current formal event index."""
from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave3"))
import run50 as R

S = R.S
VERSION = "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
FIFTY = HERE.parent / "wave4/FORMAL_ACCEPTANCE_50_2023.json"
QUEUE = S.GOAL / "daily6_future318_continuation_v2"
NEXT = "other39-daily6.51.2023"


def read_from_ledger():
    path = S.CTL / "验收记录.jsonl"
    before = S.pin(path)
    events = [json.loads(line) for line in path.read_bytes().splitlines()]
    axis = S.read(S.CTL / "阶段进度百分比_当前.json")[S.AXIS]
    assert S.pin(path) == before
    plan_ref = S.pin(S.FROZEN / "ALL_SCOPE_READY.json")
    planned = {r["task"]: r for r in S.read(plan_ref["path"])["records"]}
    original = [r for r in events if r.get("event") == S.EVENT]
    booked = {r["task_id"]: r for r in original}
    assert len(original) == len(booked) == axis["accepted_bucket_years"]
    assert len(planned) == 1024 and sum(r["keys"] for r in planned.values()) == axis["planned_keys"]
    assert all(r["slots"] == [t] and r["keys"] == planned[t]["keys"]
               and r["samples"] == planned[t].get("samples", 72) for t, r in booked.items())
    assert sum(e["keys"] for e in booked.values()) == axis["accepted_keys"]
    fifty = S.read(FIFTY)
    assert fifty["status"] == "PASS_DAILY6_50_2023_OFFICIAL" and booked[S.FOLLOW] == fifty["event"]
    S.verify_pins([fifty["candidate"], fifty["independent_rehearsal"]])
    queue = S.read(QUEUE / "QUEUE.json")["tasks"]
    previous = S.read(QUEUE / "PROGRESS.json")
    assert queue[:len(previous)] == [r["task"] for r in previous]
    remaining = [t for t in queue if t not in booked]
    assert remaining[0] == NEXT and previous[-1]["task"] == "other39-daily6.48.2023"
    unbooked = sorted(set(planned) - set(booked))
    assert unbooked == sorted(remaining)
    previous_name = queue[queue.index(NEXT) - 1]
    assert previous_name == S.FOLLOW
    return axis, booked, planned, unbooked, dict(
        ledger=before, frozen_matrix=plan_ref, formally_accepted_predecessor=S.pin(FIFTY),
        historical_queue=S.pin(QUEUE / "QUEUE.json"), historical_progress=S.pin(QUEUE / "PROGRESS.json"),
        predecessor_in_queue=previous_name, next=NEXT)


def collect_manifests(booked, planned, unbooked):
    found = subprocess.run(["rg", "--files", "--hidden", "--no-ignore", "-g", "RESULT_READY.json",
                            "-g", "native=*.jsonl.gz", "-g", "SEGMENT_READY.json", "-g", "VERIFIED_RECOVERY.json",
                            "-g", "!**/.git/**", "-g", "!**/.venv*/**", str(S.BOARD), str(S.PARALLEL)],
                           check=True, capture_output=True, text=True)
    files = list(map(Path, found.stdout.splitlines()))
    ready = {p.parent for p in files if p.name == "RESULT_READY.json"}
    shards = Counter(p.parent for p in files if p.name.startswith("native="))
    segments = [p for p in files if p.name == "SEGMENT_READY.json"]
    recoveries = [p for p in files if p.name == "VERIFIED_RECOVERY.json" and "daily6" in str(p)]
    classifications = Counter()
    closed = set()
    missing_scope_products = []
    for directory in sorted(ready):
        path = directory / "RESULT_READY.json"
        body = S.read(path)
        if body.get("version") != VERSION or body.get("origin") != "REAL":
            continue
        scope = body["scope"]
        token = f"other39-daily6.{scope['bucket']:02d}.{scope['year']}"
        if "other6_CHNR_execution" in str(path):
            classifications["single_native_CHNR_delta"] += 1
        elif token in booked:
            if body["keys"] == planned[token]["keys"]:
                closed.add(token)
                classifications["formally_booked_full_manifest"] += 1
            else:
                classifications["formally_booked_partial_or_older_manifest"] += 1
        else:
            missing_scope_products.append(dict(task=token, keys=body["keys"], pin=S.pin(path),
                                               entire_scope=body["keys"] == planned[token]["keys"]))
    orphan = []
    for folder in sorted(shards.keys() - ready):
        owner = next((p.name for p in folder.parents if re.fullmatch(r"other6_native_\d\d_\d{4}_v\d+", p.name)),
                     None)
        assert owner is not None, f"Unclassified output directory {folder}"
        _, _, bucket, year, _ = owner.split("_")
        task = f"other39-daily6.{bucket}.{year}"
        orphan.append(dict(task=task, files=shards[folder], path=str(folder), already_booked=task in booked))
    assert all(r["already_booked"] for r in orphan)
    assert closed == set(booked)
    related_segments = []
    for path in segments:
        body = S.read(path)
        compatibility_labels = [body.get(k, "") for k in ("origin", "version", "family", "task", "task_id", "status")]
        if "daily6" in str(path).lower() or any("DAILY6" in str(v).upper() for v in compatibility_labels):
            related_segments.append(S.pin(path))
    scope_letters = []
    for task in unbooked:
        bucket, year = task.split(".")[1:]
        runtime = S.GOAL / f"other6_native_{bucket}_{year}_v1"
        prep = S.FROZEN / task / "execution_v1"
        expected = [n for n in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "ORACLE_TERMINAL.json",
                                "EXPECTED_READY.json", "PARTIAL_CHECK.json") if (prep / n).exists()]
        external_b_dir = S.FROZEN / "native" / task
        native_attempts = [p for p in (runtime / "state/attempts" / task).glob("check-*/receipt.json")]
        scope_letters.append(dict(task=task, keys=planned[task]["keys"], plan_exists=(prep / "PLAN.json").exists(),
                                  historical_native_exists=runtime.exists(), expected_or_partial=expected,
                                  check_receipts=[S.pin(p) for p in native_attempts],
                                  oracle_native_folder=external_b_dir.exists()))
    return dict(readiness_manifests_scanned=len(ready), native_shard_directories=len(shards),
                daily6_manifest_classes=dict(classifications), matched_all_official_slots=len(closed),
                complete_or_partial_unbooked_manifests=missing_scope_products,
                unmanifested_native_outputs=orphan, segment_manifests_checked=len(segments),
                daily6_segment_refs=related_segments, daily6_recovery_refs=[S.pin(p) for p in sorted(recoveries)],
                unbooked_scope_details=scope_letters, market_inputs_decoded=0, producer_called=False, B_called=False)


def write(path, body):
    assert path.resolve().is_relative_to(HERE)
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def main():
    axis, booked, planned, unbooked, sources = read_from_ledger()
    inventory = collect_manifests(booked, planned, unbooked)
    reusable = inventory["complete_or_partial_unbooked_manifests"] + inventory["daily6_segment_refs"]
    prep = [r for r in inventory["unbooked_scope_details"]
            if r["historical_native_exists"] or r["expected_or_partial"] or r["check_receipts"] or r["oracle_native_folder"]]
    current, _, _, diff, still_current = read_from_ledger()
    assert axis == current and unbooked == diff and sources["ledger"] == still_current["ledger"], "INVENTORY_BASELINE_MOVED"
    year_missing = {y: dict(buckets=sum(t.endswith(y) for t in unbooked),
                            keys=sum(planned[t]["keys"] for t in unbooked if t.endswith(y)))
                    for y in ("2023", "2024", "2025")}
    write(HERE / "INVENTORY.json", dict(at=R.now(), status="REUSE_FOUND" if reusable or prep else
          "NO_REUSABLE_UNBOOKED_DAILY6_PRODUCTION_OR_B", formal=axis,
          missing_bucket_years=len(unbooked), missing_keys=sum(planned[t]["keys"] for t in unbooked),
          by_year=year_missing, source_controls=sources, inventory=inventory,
          selected=planned[NEXT] if not reusable and not prep else None))
    print(json.dumps(S.pin(HERE / "INVENTORY.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()
