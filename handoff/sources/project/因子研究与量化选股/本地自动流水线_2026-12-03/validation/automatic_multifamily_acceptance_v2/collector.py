"""Collect the finite continuation using the original three-file writer and recovery journal."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
import time
from types import FunctionType

from observations import (ANNUAL, ARCHIVES, COUNTS, FISCAL, GC, HEX, HERE, LEGACY, MOM, PERIODS, PRICE,
                          STAGE, WAIT, collect, legacy, load, need)

sys.path.insert(0, str(LEGACY))
import ledger
sys.path.pop(0)

CTL = legacy.CTL
WORK = LEGACY / "export_work"
ADOPTION = CTL / "自动多家族阶段验收收集器采用_v2.json"
EXTENSION = "multifamily_acceptance_v2"
MONTH_AXIS = "MONTH61_formal_axis_current"
EVENT = "AUTOMATIC_MULTIFAMILY_STAGE_ACCEPTED_V2"


def with_global(function, **override):
    return FunctionType(function.__code__, function.__globals__ | override, function.__name__,
                        function.__defaults__, function.__closure__)


def scope(ctx):
    return dict(parent=ctx["parent"], month19=ctx["month"], month_inventory=ctx["inventory"],
                reviewed_month_scope=ctx["review"], versions=ctx["versions"])


def independent_totals(records):
    counts = {}
    for record in records:
        key = record["kind"]
        entry = counts.setdefault(key, dict(tasks=0, structure_keys=0, independent_samples=0))
        entry["tasks"] += 1
        entry["structure_keys"] += record["structure_keys"]
        entry["independent_samples"] += record["independent_samples"]
    return counts


def record_slots(ctx, record):
    key = record["task_id"]
    need(key in ctx["nodes"] and ctx["nodes"][key]["identity"] == record["identity"]
         and record["effects"] is False and record["all_keys_independent_arithmetic"] is False
         and HEX.fullmatch(record["details"]["product"]), "ACCEPTED_RECORD_SCOPE_OR_IDENTITY")
    if key == FISCAL:
        months = record["details"]["months"]
        need(record["kind"] == "fiscal_axis" and set(months) == set(PERIODS)
             and all(n == ctx["base"]["months"][m]["total_keys"] for m,n in months.items()), "FISCAL_AXIS_SCOPE")
        slots = "fiscal_axis", months
    elif key == MOM:
        need(record["kind"] == "mom2_scope" and record["details"]["months"] == {"201001": 5190},
             "MOM2_SEPARATE_INITIAL_SCOPE")
        slots = "mom2_scope", {}
    elif key in {GC, PRICE}:
        need(record["kind"] == "program_validation" and record["details"]["program_validation"] is True,
             "PROGRAM_VALIDATION_NO_HISTORY_CREDIT")
        slots = "program_validation", {}
    else:
        need(key in ARCHIVES | {ANNUAL} and record["kind"] == "month_axis", "UNSUPPORTED_ACCEPTANCE_SCOPE")
        row = ctx["month_rows"][key]
        need((record["details"]["bucket"],record["details"]["year"]) == (row["bucket"],row["year"]),
             "WRONG_MONTH_BUCKET_YEAR")
        slots = "month_axis", {key: row["keys"]}
    expected = COUNTS[key] if key in COUNTS else (ctx["month_rows"][key]["keys"], 1464)
    need((record["structure_keys"], record["independent_samples"]) == expected, "INDEXED_SAMPLE_OR_STRUCTURE_DRIFT")
    return slots


def projection(ctl, ctx):
    raw = {n: ledger.read(ctl/n) for n in ledger.NAMES}
    need(all(raw[n] is not None for n in (ledger.EVENTS, ledger.PROGRESS)), "OFFICIAL_BASELINE_MISSING")
    index = json.loads(raw[ledger.INDEX]) if raw[ledger.INDEX] else {}
    progress = json.loads(raw[ledger.PROGRESS])
    stored = index.get(EXTENSION, {})
    records = stored.get("records", {})
    parent = ctx["parent"]
    declared19 = stored.get("month19")
    if stored:
        need(stored["schema_version"] == 2 and stored["parent"] == parent
             and stored["stage"] == STAGE and stored["efficacy_authorized"] is False
             and (declared19 is None or declared19 == ctx["month"]), "EXISTING_V2_LEDGER_VERSION_OR_SCOPE")
    legacy_view = json.loads(raw[ledger.PROGRESS])
    v1_progress = legacy_view[ledger.AXIS]
    if FISCAL in records:
        _, months = record_slots(ctx, records[FISCAL])
        need(set(months) <= set(v1_progress["accepted_periods"]), "CHECKPOINT_OLD_PROGRESS_MISMATCH")
        v1_progress["accepted_periods"] = [m for m in v1_progress["accepted_periods"] if m not in months]
        v1_progress["accepted_keys"] -= sum(months.values())
    legacy_snapshot = with_global(ledger.ledger_snapshot,
        read=lambda path: ledger.wire(legacy_view) if path.name == ledger.PROGRESS else raw[path.name])(ctl, ctx["base"])
    old_required = set(ctx["base"]["nodes"]) - {legacy.FIRST}
    legacy_complete = set(legacy_snapshot["index"]["pairs"]) == old_required
    if records:
        need(legacy_complete, "OLD_NINE_OFFICIAL_EXPORTS_INCOMPLETE")
    index = legacy_snapshot["index"]
    fiscal = dict(legacy_snapshot["official"])
    month = dict(ctx["month_baseline"])
    need(len(month) == 224 and sum(month.values()) == 6605934, "PINNED_MONTH61_HISTORY_BASELINE")
    events = {}
    for line in raw[ledger.EVENTS].splitlines():
        entry = json.loads(line)
        if entry.get("event") == EVENT:
            key = entry["task_id"]
            need(key not in events, "DUPLICATE_V2_ACCEPTANCE_EVENT")
            events[key] = entry
    need(set(events) == set(records), "V2_INDEX_EVENT_CONFLICT")
    for key, record in records.items():
        need(key == record["task_id"], "V2_RECORD_INDEX_KEY")
        axis, additions = record_slots(ctx, record)
        entry = events[key]
        need(entry["product"] == record["details"]["product"] and entry["identity"] == record["identity"]
             and entry["structure_keys"] == record["structure_keys"] and entry["independent_samples"] == record["independent_samples"]
             and entry["formal_axis_keys"] == sum(additions.values()) and entry["slots"] == list(additions)
             and entry["stage"] == STAGE and entry["effects"] is False, "V2_EVENT_EVIDENCE_DRIFT")
        if additions:
            existing = fiscal if axis == "fiscal_axis" else month
            need(not set(additions) & set(existing), "REPEATED_ACCEPTED_AXIS_SLOT")
            existing.update(additions)
    month_progress = progress[MONTH_AXIS]
    need(month_progress["accepted_bucket_years"] == len(month) and month_progress["accepted_keys"] == sum(month.values())
         and month_progress["total_bucket_years"] == 1024 and month_progress["total_keys"] == 29870297,
         "OFFICIAL_MONTH61_BASELINE_OR_COVERAGE_CONFLICT")
    fiscal_progress = progress[ledger.AXIS]
    need(set(fiscal_progress["accepted_periods"]) == set(fiscal) and sum(fiscal.values()) == fiscal_progress["accepted_keys"],
         "OFFICIAL_FISCAL_ROLLUP_CONFLICT")
    return dict(raw=raw, index=index, progress=progress, records=records, month=month, fiscal=fiscal,
                old_nine_exported=legacy_complete)


def existing_matches(old, current):
    return old["identity"] == current["identity"] and old["details"]["product"] == current["details"]["product"] and (
        old["task_id"] in ARCHIVES or old["sqlite_result_identity"] == current["sqlite_result_identity"])


def changes(ctl, snapshot, verified, *, ctx):
    need(snapshot["old_nine_exported"], "OLD_NINE_OFFICIAL_EXPORTS_INCOMPLETE")
    progress = snapshot["progress"]
    index = snapshot["index"]
    records = dict(snapshot["records"])
    fiscal, month = snapshot["fiscal"], snapshot["month"]
    events = snapshot["raw"][ledger.EVENTS]
    added = []
    stamp = ledger.now()
    for record in verified:
        key = record["task_id"]
        axis, additions = record_slots(ctx, record)
        if key in records:
            need(existing_matches(records[key], record), "PREVIOUSLY_ACCEPTED_PRODUCT_DRIFT:" + key)
            continue
        if additions:
            existing = fiscal if axis == "fiscal_axis" else month
            need(not set(additions) & set(existing), "DUPLICATE_AXIS_SLOT:" + key)
            existing.update(additions)
        records[key] = record
        events += (json.dumps(dict(event=EVENT, task_id=key, at=stamp, stage=STAGE, effects=False,
            identity=record["identity"], product=record["details"]["product"], slots=list(additions),
            formal_axis_keys=sum(additions.values()), structure_keys=record["structure_keys"],
            independent_samples=record["independent_samples"], all_keys_independent_arithmetic=False),
            ensure_ascii=False, sort_keys=True) + "\n").encode()
        added.append(key)
    if not added:
        return [], {}
    if any(record_slots(ctx, records[k])[0] == "fiscal_axis" for k in added):
        row = progress[ledger.AXIS]
        row.update(accepted_periods=list(fiscal), accepted_keys=sum(fiscal.values()),
                   percent=100*sum(fiscal.values())/row["planned_keys"], latest_receipt=str(ctl/ledger.INDEX))
    if any(record_slots(ctx, records[k])[0] == "month_axis" for k in added):
        row = progress[MONTH_AXIS]
        row.update(accepted_bucket_years=len(month), accepted_keys=sum(month.values()),
                   percent=100*sum(month.values())/row["total_keys"], latest_receipt=str(ctl/ledger.INDEX))
    index[EXTENSION] = dict(schema_version=2, parent=ctx["parent"], month19=ctx["month"],
                            stage=STAGE, efficacy_authorized=False,
                            records=records, coverage=independent_totals(records.values()))
    progress["at"] = stamp
    encoded = {ledger.INDEX:ledger.wire(index), ledger.EVENTS:events, ledger.PROGRESS:ledger.wire(progress)}
    need(all(len(raw) <= 16 << 20 for raw in encoded.values()), "OFFICIAL_CONTROL_FILE_CAP")
    return added, encoded


def publish(ctl, work, ctx, snapshot, verified, *, before_replace=lambda _: None):
    def build(ctl, snapshot, records):
        return changes(ctl, snapshot, records, ctx=ctx)
    configured_commit = with_global(ledger.commit, changes=build)
    return configured_commit(ctl, work, snapshot, verified, before_replace=before_replace)


def read_report(ctx):
    current = collect(ctx)
    try:
        if (WORK/"active.json").is_file():
            current["official"] = None
            current["ledger_wait"] = "SHARED_WRITER_JOURNAL_ACTIVE"
            return current
        s = projection(CTL, ctx)
        need(all(ledger.read(CTL/name) == raw for name,raw in s["raw"].items()), "OFFICIAL_SNAPSHOT_MOVED")
        current["official"] = dict(old_nine_exported=s["old_nine_exported"], fiscal_periods=len(s["fiscal"]),
                                  fiscal_keys=sum(s["fiscal"].values()), month_bucket_years=len(s["month"]),
                                  month_keys=sum(s["month"].values()), published=sorted(s["records"]))
        current["eligible"] = ([r["task_id"] for r in current["records"] if r["task_id"] not in s["records"]]
                               if s["old_nine_exported"] and current["old_nine_passed"] else [])
        for r in current["records"]:
            key = r["task_id"]
            if key in s["records"] and not existing_matches(s["records"][key], r):
                current["failures"].append(dict(task_id=key, reason="PREVIOUSLY_ACCEPTED_PRODUCT_DRIFT"))
    except (OSError, ValueError, KeyError, TypeError) as err:
        current["official"] = None
        current["failures"].append(dict(reason=str(err), code="OFFICIAL_BASELINE_REJECTED"))
    return current


def authority(ctx, expected):
    cache = ctx["cache"]
    cfg, pin = cache.doc(ADOPTION, {"sha256":expected})
    manifest, manifest_pin = cache.doc(HERE/"delivery_manifest.json")
    need(cfg["schema_version"] == 2 and cfg["status"] == "ROOT_ADOPTED_AUTOMATIC_MULTIFAMILY_EXPORT"
         and cfg["stage"] == STAGE and cfg["efficacy_authorized"] is False
         and cfg["selection"] == scope(ctx) and cfg["collector"] == manifest_pin
         and cfg["allowed_outputs"] == [str(CTL/n) for n in ledger.NAMES]
         and cfg["shared_work"] == str(WORK), "EXACT_ROOT_MULTIFAMILY_ADOPTION")
    legacy_terminal = cfg["legacy_nine_terminal"]
    need(Path(legacy_terminal["path"]).parent in {CTL, HERE.parent.parent/"controller_checks"},
         "OLD_COLLECTOR_TERMINAL_PROOF_PATH")
    terminal = cache.bound(legacy_terminal)
    need(terminal["status"] == "V1_COLLECTOR_NATURALLY_TERMINAL"
         and type(terminal["native_exit"]) is int and terminal["native_exit"] == 0
         and terminal["verified"] == 9 and terminal["pending"] == 0
         and terminal["scope_bundle"] == ctx["base"]["bundle"], "OLD_COLLECTOR_NOT_TERMINAL")
    for item in manifest["code_files"]:
        cache.hash_file(item, limit=4<<20)
    return pin


def export_once(ctx, adoption_sha):
    authority(ctx, adoption_sha)
    with ledger.writer(WORK):
        authority(ctx, adoption_sha)
        recovered = ledger.recover(CTL, WORK)
        before = projection(CTL, ctx)
        observed = collect(ctx)
        need(observed["old_nine_passed"], "PREVIOUS_NINE_NOT_ALL_PASSED")
        accepted_alerts = {e.get("task_id") for e in observed["failures"]} & set(before["records"])
        need(not accepted_alerts, "PREVIOUS_ACCEPTANCE_EVIDENCE_DRIFT:" + ",".join(sorted(accepted_alerts)))
        added = publish(CTL, WORK, ctx, before, observed["records"])
    return dict(recovered=recovered or [], added=added, observation=observed)


def plan(ctx):
    return dict(stage=STAGE, effects=False, selection=scope(ctx),
                fixed_tasks={k:ctx["nodes"][k]["identity"] for k in sorted(set(ctx["nodes"])-set(ctx["base"]["nodes"]))},
                previous_unchanged=len(ctx["base"]["nodes"]), formal_definitions=527,
                month_axis_task_count=1024, month_axis_keys=29870297,
                waiting_for_explicit_month19_binding=ctx["month"] is None,
                write_targets=[str(CTL/n) for n in ledger.NAMES], shared_writer=str(WORK))


def emit(obj):
    print(json.dumps(obj, ensure_ascii=False, sort_keys=True), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan","dry-run","follow","export"))
    parser.add_argument("--month19-binding-sha256")
    parser.add_argument("--adoption-sha256")
    parser.add_argument("--interval", type=int, default=30)
    parser.add_argument("--timeout", type=int, default=14400)
    args = parser.parse_args(argv)
    try:
        need(args.action!="export" or args.adoption_sha256 is not None, "EXPORT_REQUIRES_ADOPTION")
        need(not args.adoption_sha256 or args.action in {"export","follow"}, "ADOPTION_ONLY_FOR_WRITER_ACTION")
        ctx = load(args.month19_binding_sha256)
        if args.action == "plan":
            emit(plan(ctx))
            return 0
        if args.action == "dry-run":
            report = read_report(ctx)
            emit(report)
            return int(bool(report["failures"]))
        need(1 <= args.interval <= 60 and args.timeout > 0, "INTERVAL_OR_TIMEOUT")
        end = time.monotonic()+args.timeout
        previous = None
        while True:
            application = export_once(ctx,args.adoption_sha256) if args.adoption_sha256 else None
            report = application["observation"] if application else read_report(ctx)
            current = (report["states"], report["paused"], report["failures"])
            if current != previous or (application and (application["added"] or application["recovered"])):
                emit(application or report)
                previous = current
            if args.action == "export" or not set(report["states"].values()) & WAIT:
                return int(bool(report["failures"]))
            if report["paused"] and not set(report["states"].values()) & {"running","checking"}:
                return 3
            if time.monotonic() >= end:
                return 3
            time.sleep(min(args.interval, max(0,end-time.monotonic())))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as err:
        emit(dict(status="REJECTED", reason=str(err), stage=STAGE, effects=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
