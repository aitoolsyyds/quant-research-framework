"""Task-level calculation-correctness checks and the scheduler report boundary."""
import argparse
from contextlib import redirect_stdout
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sys
from tempfile import NamedTemporaryFile
from types import ModuleType

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
NUM = PROJECT / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL = PROJECT / "中控/新中控接手_2026-12-01"
B121 = NUM / "B_MONTH61后续波通用票据与05_06准备_v121/wave_handoff.py"
B121_SHA = "3591e05a1de17802e39104ba2da4e8f745d6a05e53d4f11e13ead100224887ad"
STAGE = "calculation_correctness_only"
COVERAGE_FIELDS = {"mode", "checked", "expected", "differences"}
RECEIPT_FIELDS = {"schema_version", "task_id", "task_identity", "status", "complete", "scope",
                  "observed", "comparison", "limitations", "artifacts"}
MIB = 2**20
ARCHIVE_REQUEST = HERE / "month61_10_2010.json"


def require(condition, name):
    if not condition:
        raise ValueError(name)


def file_bytes(path, cap, expected_sha=None):
    require(path.is_absolute() and path == path.resolve(), "NON_CANONICAL_FILE")
    require(not any("dependency_windows" in component for component in path.parts), "FORBIDDEN_INPUT")
    with path.open("rb") as handle:
        before = os.fstat(handle.fileno())
        require(0 < before.st_size <= cap, "READ_SIZE_LIMIT")
        data = handle.read(before.st_size + 1)
        after = os.fstat(handle.fileno())
    current = path.stat()
    identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns)
    require(len(data) == before.st_size and identity(before) == identity(after) == identity(current),
            "FILE_CHANGED_DURING_READ")
    pin = {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}
    require(expected_sha is None or expected_sha == pin["sha256"], f"FILE_VERSION_DRIFT: {path}")
    return data, pin


def pinned(ref, cap):
    require(valid_pin(ref), "INVALID_PIN")
    data, actual = file_bytes(Path(ref["path"]), cap, ref["sha256"])
    require(actual == ref, "PIN_SIZE_DRIFT")
    return data


def valid_pin(pin):
    return (type(pin) is dict and set(pin) == {"path", "bytes", "sha256"}
            and type(pin["path"]) is str and Path(pin["path"]).is_absolute()
            and type(pin["bytes"]) is int and pin["bytes"] > 0
            and type(pin["sha256"]) is str and re.fullmatch("[0-9a-f]{64}", pin["sha256"]) is not None)


def coverage(mode, checked, expected, differences):
    return dict(mode=mode, checked=checked, expected=expected, differences=differences)


def artifact(ref):
    return {key: ref[key] for key in ("path", "sha256")}


def validate_coverage(part, mode):
    require(type(part) is dict and set(part) == COVERAGE_FIELDS and part["mode"] == mode
            and all(type(part[k]) is int for k in ("checked", "expected", "differences"))
            and part["checked"] == part["expected"] > 0 and part["differences"] == 0,
            "INCOMPLETE_OR_DIFFERING_CHECK")


def receipt(task_id, task_identity, scope, structure, numeric, versions, pins, artifacts,
            comparison, limitations):
    """Emit the scheduler's success record only after independent comparisons."""
    require(type(task_id) is str and task_id and re.fullmatch("[0-9a-f]{64}", task_identity),
            "CHECK_TASK_BINDING")
    require(scope["stage"] == STAGE and scope["efficacy_authorized"] is False, "CHECK_STAGE_MISMATCH")
    require(comparison["mode"] in ("exact", "tolerance") and comparison["passed"] is True,
            "FAILED_COMPARISON")
    validate_coverage(structure, "full")
    validate_coverage(numeric, "prespecified_sample")
    require(pins and artifacts and versions and all(valid_pin(p) for p in pins) and
            all(valid_pin(p) and p in pins for p in artifacts) and
            len({p["path"] for p in pins}) == len(pins), "INVALID_EVIDENCE_PINS")
    return dict(schema_version=1, task_id=task_id, task_identity=task_identity, status="passed",
                complete=True, scope=scope,
                observed=dict(counts=dict(structure=structure, numeric=numeric), versions=versions, pins=pins),
                comparison=comparison, limitations=limitations, artifacts=[artifact(p) for p in artifacts])


def scheduler_context(task_id, local_identity):
    required = {"PIPELINE_TASK_ID", "PIPELINE_TASK_IDENTITY", "PIPELINE_ATTEMPT",
                "PIPELINE_RUN_MODE", "PIPELINE_RECEIPT"}
    present = required.intersection(os.environ)
    if not present:
        return local_identity, None
    require(present == required and os.environ["PIPELINE_TASK_ID"] == task_id
            and re.fullmatch("[0-9a-f]{64}", os.environ["PIPELINE_TASK_IDENTITY"])
            and re.fullmatch("[1-9][0-9]*", os.environ["PIPELINE_ATTEMPT"])
            and os.environ["PIPELINE_RUN_MODE"] in {"fresh", "checkpoint", "reuse"}, "CHECK_ATTEMPT_BINDING")
    path = Path(os.environ["PIPELINE_RECEIPT"])
    require(path.is_absolute() and path == path.resolve() and not path.exists(), "CHECK_RECEIPT_MUST_BE_FRESH")
    return os.environ["PIPELINE_TASK_IDENTITY"], path


def exclusive_json(path, doc):
    # Link is an atomic publish that cannot replace any earlier receipt.
    payload = (json.dumps(doc, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n").encode()
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
            os.link(tmp, path)
        finally:
            tmp.unlink()


def checked_replay_events(result, accepted):
    """Bind every replayed result, coordinate, and expectation to the previously accepted readset."""
    fields = {"path", "bytes", "sha256", "opens", "role"}
    events = result["real_output_and_oracle_read_events"]
    reference = accepted["real_output_and_oracle_read_events"]
    require(type(events) is list and events and all(
        type(e) is dict and set(e) == fields and valid_pin({k: e[k] for k in ("path", "bytes", "sha256")})
        and type(e["opens"]) is int and e["opens"] == 1 and e["role"] in {"current_payload", "control"}
        for e in events), "ARCHIVED_REPLAY_EVENT_SCHEMA")
    require(len(reference) == len(events) == len({e["path"] for e in events})
            and {e["path"]: e for e in events} == {e["path"]: e for e in reference},
            "ARCHIVED_EXACT_REPLAY_READSET")
    for role, cap in (("current_payload", 32 * MIB), ("control", 64 * MIB)):
        require(sum(e["bytes"] for e in events if e["role"] == role) <= cap, "ARCHIVED_REPLAY_BYTE_CAP")
    return events


def rehash_replay_events(result, accepted):
    events = checked_replay_events(result, accepted)
    for e in events:
        pinned({k: e[k] for k in ("path", "bytes", "sha256")}, 32 * MIB)
    return {"files": len(events), "encoded_bytes": sum(e["bytes"] for e in events if e["role"] == "current_payload"),
            "control_bytes": sum(e["bytes"] for e in events if e["role"] == "control")}


def archived_month61(args, config):
    require(set(config) == {"schema_version", "stage", "efficacy_authorized", "task_id", "family",
                           "index", "previous_acceptance", "previous_comparison", "ticket", "slot",
                           "structure_keys", "sample_keys"}, "ARCHIVED_REQUEST_SCHEMA")
    require(config["family"] == "MONTH61" and type(config["slot"]) is list and len(config["slot"]) == 2
            and all(type(v) is int for v in config["slot"]), "ARCHIVED_SCOPE")
    slot = tuple(config["slot"])
    y = str(slot[1])
    index = Path(config["index"]["path"])
    acceptance = Path(config["previous_acceptance"]["path"])
    require(index.parent == acceptance.parent == CTL, "ARCHIVED_CONTROLLER_SOURCE")
    accepted = json.loads(pinned(config["previous_acceptance"], MIB))
    old = json.loads(pinned(config["previous_comparison"], MIB))
    label = f"{slot[0]:02}_{slot[1]}"
    approved = accepted["jobs"][label]
    require(accepted["status"] == "ACCEPTED_COMPLETE_YEAR_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY"
            and accepted["effects"] is False and accepted["all_keys_independent_arithmetic"] is False
            and approved["comparison"] == config["previous_comparison"]
            and (approved["bucket"], approved["year"]) == slot
            and (approved["keys"], approved["samples"]) == (config["structure_keys"], config["sample_keys"])
            and old["readset_sha256"] == config["ticket"]["sha256"], "ARCHIVED_ACCEPTANCE_SCOPE")
    data, code_pin = file_bytes(B121, MIB, B121_SHA)
    bridge = ModuleType("_pipeline_frozen_b121")
    bridge.__file__ = str(B121)
    exec(compile(data, str(B121), "exec"), vars(bridge))
    handoff = bridge.original()
    controls = handoff.Controls()
    index_ref, wave, jobs, production, plan = bridge.load_policy(controls, handoff, index, config["index"]["sha256"])
    require(index_ref == config["index"] and slot in jobs, "ARCHIVED_INDEX_BINDING")
    bridge.connect(handoff, production, plan, jobs)
    archive = wave["archive"]
    product_dir, _ = handoff.expected_paths(archive, slot)
    ticket_path = product_dir / "comparison_ticket.json"
    ticket, ticket_ref = handoff.parse_ticket(controls, ticket_path, index_ref, wave["comparison"], slot,
                                             wave["bucket_independent_expected_ready"][str(slot[0])], archive)
    require(ticket_ref == config["ticket"], "ARCHIVED_TICKET_BINDING")
    job = jobs[slot]
    committed = ticket["years"][0]["result_ready"]
    json.loads(pinned(committed, MIB))
    require((job["expected_keys"], job["oracle_anchor_count"]) ==
            (config["structure_keys"], config["sample_keys"]), "ARCHIVED_PLANNED_COUNTS")
    require(handoff.receipt_verified(old, 0, ticket_ref["sha256"], slot[1], job), "ARCHIVED_PREVIOUS_COMPARISON")
    output = args.output
    run_receipt = output / "verification.json"
    if run_receipt.is_file():
        actual, _ = file_bytes(run_receipt, MIB)
        prior = json.loads(actual)
        allowed_identity = {args.task_identity}
        if os.environ.get("PIPELINE_RUN_MODE") == "reuse":
            allowed_identity.add(args.sha256)  # Adopt this check's exact prior standalone run.
        require(set(prior) == RECEIPT_FIELDS and prior["complete"] is True and prior["status"] == "passed"
                and prior["task_id"] == config["task_id"] and prior["task_identity"] in allowed_identity
                and prior["scope"]["request_sha256"] == args.sha256, "ARCHIVED_REPEAT_BINDING")
        counts = prior["observed"]["counts"]
        structure, numeric = counts["structure"], counts["numeric"]
        result_path = output / f"run_{label}_{ticket_ref['sha256'][:12]}" / "result.json"
        candidates = [p for p in prior["observed"]["pins"] if p["path"] == str(result_path)]
        require(len(candidates) == 1, "ARCHIVED_REPEAT_RESULT_PIN")
        for record in prior["observed"]["pins"]:
            data = pinned(record, MIB)
            if record == candidates[0]:
                replay = json.loads(data)
        require(handoff.receipt_verified(replay, 0, ticket_ref["sha256"], slot[1], job), "ARCHIVED_REPLAY_RESULT")
        verified = rehash_replay_events(replay, old)
        observed_members = {e["path"]: {k: e[k] for k in ("path", "bytes", "sha256")}
                            for e in replay["real_output_and_oracle_read_events"]}
        require(all(observed_members.get(ref["path"]) == ref for ref in ticket["commits"]),
                "ARCHIVED_REPLAY_COMMIT_CLOSURE")
        print(json.dumps({"event": "ARCHIVED_PAYLOAD_HASH_READBACK", **verified}), file=sys.stderr, flush=True)
        evidence = {ref["path"]: ref for ref in [*prior["observed"]["pins"], committed, *ticket["commits"]]}
        return receipt(config["task_id"], args.task_identity, prior["scope"], structure, numeric,
                       prior["observed"]["versions"], list(evidence.values()), [committed, *ticket["commits"]],
                       prior["comparison"], prior["limitations"])
    require(not output.exists(), "ARCHIVED_ATTEMPT_ALREADY_EXISTS")
    require(shutil.disk_usage(output.parent).free >= 8 * 2**30 + 64 * MIB, "ARCHIVED_DISK_RESERVE")
    output.mkdir(exist_ok=False)
    engine = handoff.engine(controls, ticket, ticket_ref, slot, job, archive, output)
    with redirect_stdout(sys.stderr):
        result_code = engine.compare(ticket_path, ticket_ref["sha256"])
    result_path = engine.output_location(*slot, ticket_ref["sha256"]) / "result.json"
    found, result_ref = file_bytes(result_path, MIB)
    result = json.loads(found)
    require(handoff.receipt_verified(result, result_code, ticket_ref["sha256"], slot[1], job),
            "ARCHIVED_NUMERICAL_COMPARISON_FAILED")
    row = result["years"][y]
    require({k: v for k, v in row.items() if k != "result_sha256"}
            == {k: v for k, v in old["years"][y].items() if k != "result_sha256"},
            "ARCHIVED_READBACK_COVERAGE_OR_COMPARISON_DRIFT")
    budget = result["real_output_and_oracle_budget"]
    require(result["raw_market_opens"] == result["not_released_results_opened"] == result["A73_quote_payload_opens"] == 0
            and budget["current_payload"] <= 32 * MIB and budget["arrow"] <= 256 * MIB
            and budget["control"] + result["metered_control_bytes"] <= 64 * MIB
            and result["peak_rss_bytes"] <= 1024 * MIB, "ARCHIVED_COMPARISON_RESOURCES")
    checked_replay_events(result, old)
    require(sum(p.stat().st_size for p in output.rglob("*") if p.is_file()) < 64 * MIB,
            "ARCHIVED_OUTPUT_BUDGET")
    doc = receipt(config["task_id"], args.task_identity,
                  dict(family=config["family"], stage=STAGE, efficacy_authorized=False,
                       bucket=slot[0], year=slot[1], request_sha256=args.sha256),
                  coverage("full", row["full_keys"], config["structure_keys"], row["differences"]["structure"]),
                  coverage("prespecified_sample", row["sample_keys"], config["sample_keys"], row["differences"]["sample"]),
                  dict(ticket=ticket_ref["sha256"], b121=B121_SHA, b108=handoff.KERNEL_SHA),
                  [code_pin, index_ref, ticket_ref, config["previous_acceptance"], config["previous_comparison"],
                   committed, result_ref, *ticket["commits"]], [committed, *ticket["commits"]],
                  dict(mode="tolerance", passed=True, abs=1e-12, rel=1e-10, max_abs_error=row["max_abs_error"]),
                  ["One previously accepted MONTH61 year only", "Independent arithmetic covers prespecified samples",
                   "Actual publication and economic efficacy outside this check"])
    exclusive_json(run_receipt, doc)
    return doc


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("request", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("output", type=Path)
    args = parser.parse_args(argv)
    task_id, family = "archive_month61_10_2010", "MONTH61"
    try:
        require(args.request == ARCHIVE_REQUEST and args.output.is_absolute() and args.output == args.output.resolve()
                and args.output.parent == HERE / "runs", "EXACT_OWN_ARCHIVED_SCOPE_AND_OUTPUT")
        require(re.fullmatch("[0-9a-f]{64}", args.sha256), "REQUEST_SHA_SCHEMA")
        raw, _ = file_bytes(args.request, MIB, args.sha256)
        config = json.loads(raw)
        require(type(config["schema_version"]) is int and config["schema_version"] == 1 and config["stage"] == STAGE
                and config["efficacy_authorized"] is False and config["task_id"] == task_id
                and config["family"] == family, "ARCHIVED_STAGE_OR_TASK")
        for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "ARROW_NUM_THREADS"):
            os.environ[key] = "2"
        args.task_identity, scheduler_receipt = scheduler_context(task_id, args.sha256)
        require(scheduler_receipt is None or os.environ["PIPELINE_RUN_MODE"] == "reuse",
                "ARCHIVED_ONLY_REUSE_MODE")
        print(json.dumps({"event": "VALIDATION_START", "pid": os.getpid()}, sort_keys=True), file=sys.stderr, flush=True)
        doc = archived_month61(args, config)
        if scheduler_receipt:
            exclusive_json(scheduler_receipt, doc)
        code = 0
    except FileNotFoundError as exc:
        code = 2
        doc = dict(status="blocked", task_id=task_id, reason=f"REQUIRED_ARTIFACT_MISSING: {exc.filename}")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        code = 1
        doc = dict(status="failed", task_id=task_id, reason=f"{type(exc).__name__}: {exc}")
    print(json.dumps(doc, ensure_ascii=False, sort_keys=True, allow_nan=False), flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
