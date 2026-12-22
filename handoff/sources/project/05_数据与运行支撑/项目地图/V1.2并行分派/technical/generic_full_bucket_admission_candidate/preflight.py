"""Lock-free evidence preflight for the frozen PRICE265 03/2010 bucket."""

import argparse
from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
TECH = HERE.parent
ROOT = HERE.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
GEN = GOAL / "technical_generic_scope_execution_v2"
ORIGINAL = GEN / "scopes/bucket_03/2010"
FORMAL = FACTOR / "中控/新中控接手_2026-12-01"
FULL = GOAL / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json"
ADOPTED = TECH / "wave10/moderator_live_acceptance_1608/FORMAL_CONTROLLER_ACCEPTANCE.json"
COLLECTOR = GOAL / "technical_bucketyear_collection_v1"
PLAN = GOAL / "technical_bucket03_2010_production_v1/PLAN.json"
SCOPE = "tech265.03.2010"
SECURITY_AXIS = "PRICE265_security_year_acceptance_v1"
BUCKET_AXIS = "PRICE265_formal_axis_current"
BUCKET_EVENT = "PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1"
SECURITY_EVENT = "PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1"
VERSIONED = 192707
EXPECTED_HASHES = {
    COLLECTOR / "collect.py": "fb67c5c7c84e6e2e121e5e53a95b44eb60a9e8a7b776d6fcf21b8f8bd01fd903",
    COLLECTOR / "post.py": "a8e7bcf3828e6ccf87c75d2832aeb5fc24221da1bb31380c110d47b52fc829fb",
    GOAL / "technical_generic_execution_queue_v1/evidence.py": "810708456bdec54c3961ae8202ebafe59336c3a3bf1f1f0d2947b0a13b3b0406",
    FULL: "4405bf68da6f49c151c106e971f2bc2cc973af5600a15110368e7790b52c8051",
    ORIGINAL / "TARGETS.json": "844534456dbf90eafac0ae1570923c8c5948a5114734f8a0ca27b583d2429a84",
    ORIGINAL / "PRESPECIFIED_READY.json": "5c3c5c945c81229edd93632721154679a086f38729d772c6b844a7f468a4567d",
    ORIGINAL / "EXPECTED_READY.json": "e02f128172b7561cfe302f4481d9f4711a8ba8ae3f3c0d0e9e744bef52d970ac",
}
TECH_PIN_CACHE = {}
OWNERS = {
    107907: ORIGINAL,
    114563: TECH / "wave4",
    123907: TECH / "wave3",
    123971: TECH / "wave6",
    124483: TECH / "wave6",
    176451: TECH / "wave3",
    186819: TECH / "wave7",
    188611: TECH / "wave5",
    188803: TECH / "wave7",
    192451: TECH / "wave8",
    192707: TECH / "wave9",
    193155: TECH / "wave5",
    195267: TECH / "wave18_next_coverage",
    195523: TECH / "wave18_next_coverage",
    195587: TECH / "wave19_next_coverage",
    195651: TECH / "wave5",
    195971: TECH / "wave19_next_coverage",
}


def load_module(path, name):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read(path):
    return json.loads(path.read_bytes())


def checked(evidence, ref):
    path = Path(ref["path"])
    if not path.is_relative_to(TECH):
        return evidence.checked(ref)
    evidence.need(path.is_absolute() and path.resolve() == path and path.suffix != ".lock",
                  "ISOLATED_ARTIFACT_PATH")
    stats = path.stat()
    signature = (stats.st_dev, stats.st_ino, stats.st_size, stats.st_mtime_ns)
    item = TECH_PIN_CACHE.get(path)
    if item is None or item[0] != signature:
        item = TECH_PIN_CACHE[path] = signature, evidence.pin(path)
    evidence.need(item[1] == ref, f"ISOLATED_ARTIFACT_VERSION_DRIFT:{path}")
    return path


def document(evidence, ref):
    return read(checked(evidence, ref))


def frozen():
    from hashlib import file_digest
    for path, expected in EXPECTED_HASHES.items():
        with path.open("rb") as stream:
            if file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError(f"FROZEN_SOURCE_VERSION_DRIFT:{path}")
    evidence = load_module(GOAL / "technical_generic_execution_queue_v1/evidence.py", "_price265_generic_read_only")
    meta = evidence.verify_expected(read(PLAN)["scope"])
    own, _, target, pre, _, wanted, _, _ = meta
    evidence.need(own == ORIGINAL and target["target_sha256"] == evidence.digest(target["targets"]),
                  "EXACT_FROZEN_ORIGINAL_SCOPE")
    full = read(FULL)
    evidence.need(len(full["rows"]) == full["partitions"] == 1024 and
                  sum(row["keys"] for row in full["rows"]) == full["keys"] == 3243359220 and
                  {r["scope_id"] for r in full["rows"]} ==
                  {f"tech265.{bucket:02}.{year}" for bucket in range(64) for year in range(2010, 2026)},
                  "ORIGINAL_DISJOINT_FULL_SCOPE")
    partition, = (r for r in full["rows"] if r["scope_id"] == SCOPE)
    inventory = evidence.original.doc(partition["year_scope"])
    axis = {r["native"]: r for r in inventory["jobs"] if r["native"] % 64 == 3}
    days = {int(n): values for n, values in target["targets"].items()}
    evidence.need(set(days) == set(axis) and len(days) == partition["native_years"] and
                  target["component_keys"] == partition["keys"] == sum(len(d) * 316 for d in days.values()),
                  "EXACT_FROZEN_OWNER_CENSUS")
    for native, sessions in days.items():
        validate_target(evidence, native, sessions, axis[native])
    declared = {n: sorted(tuple(r["key"]) for r in wanted if r["key"][1] == f"SHARADAR:{n}") for n in days}
    evidence.need(set(OWNERS) <= set(days) and sum(map(len, declared.values())) == pre["sample_cases"],
                  "FROZEN_ORIGINAL_SAMPLE_COUNTS")
    return evidence, meta, partition, days, declared


def validate_target(evidence, native, days, frozen_axis):
    evidence.need(native == frozen_axis["native"] and native % 64 == 3 and
                  days == sorted(set(days)) and all(day.startswith("2010-") for day in days) and
                  len(days) == frozen_axis["observations"] and len(days) * 316 == frozen_axis["component_keys"] and
                  evidence.digest(days) == frozen_axis["observation_dates_sha256"], "WRONG_FROZEN_NATIVE_TARGET")


def official_view(evidence):
    paths = [FORMAL / name for name in ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")]
    before = [p.stat() for p in paths]
    progress = read(paths[0])
    events = [json.loads(line) for line in paths[1].read_bytes().splitlines()]
    refs = [evidence.pin(p) for p in paths]
    seal = lambda stats: [(s.st_dev, s.st_ino, s.st_mtime_ns, s.st_size) for s in stats]
    evidence.need(seal(before) == seal([p.stat() for p in paths]), "OFFICIAL_CONTROL_VIEW_CHANGED_DURING_READ")
    scoped = {k: r for k, r in progress.get(BUCKET_AXIS, {}).get("accepted_scopes", {}).items()}
    logged = [r for r in events if r.get("event") == BUCKET_EVENT]
    evidence.need(len(logged) == len(scoped) and {r["scope_id"] for r in logged} == set(scoped),
                  "OFFICIAL_BUCKET_AXIS_EVENT_DRIFT")
    for event in logged:
        row = scoped[event["scope_id"]]
        evidence.need(all(event[k] == row[k] for k in ("keys", "evidence", "prespecified_cases", "full_scope_partition_sha256")),
                      "OFFICIAL_BUCKET_EVENT_RECORD_DRIFT")
    edition, = (r for r in events if r.get("event") == SECURITY_EVENT and r["security_year"] == "SHARADAR:192707/2010")
    evidence.need(progress[SECURITY_AXIS]["accepted_security_years"][edition["security_year"]] == edition["record"] and
                  edition["structure_keys_delta"] == edition["bucket_year_keys_delta"] == 0,
                  "OFFICIAL_VERSIONED_NATIVE_AXIS_DRIFT")
    return scoped, edition["record"], refs


def phase(evidence, parent, kind, argv_end):
    launch_ref, exit_ref = (evidence.pin(parent / f"{kind}.{suffix}.json") for suffix in ("launch", "exit"))
    launch, terminal = (document(evidence, ref) for ref in (launch_ref, exit_ref))
    evidence.need(launch["argv"][-len(argv_end):] == argv_end and type(terminal["native_exit"]) is int and
                  terminal["native_exit"] == 0 and terminal["source"] == "OWN_SUBPROCESS_WAIT" and
                  terminal["reason"] is None and terminal["pid"] == launch["pid"] == terminal["identity"][0] and
                  terminal["identity"] == launch["identity"] and launch["rss_cap"] == 1 << 30 and
                  0 < terminal["peak_sampled_rss"] <= launch["rss_cap"], "OWNER_NATIVE_WAIT_OR_SOURCE_DRIFT")
    return terminal["pid"], {"launch": launch_ref, "exit": exit_ref}


def commits(evidence, output, native, days, ref, marker):
    folder = output / str(native)
    ready = document(evidence, ref)
    binding = ready["binding"]
    expected = 316 * len(days)
    evidence.need(Path(ref["path"]) == output / "READY.json" and ready["keys"] == expected and
                  ready["effects"] is False and len(ready["natives"]) == 1 and
                  read(output / "SCOPE.json") == binding and binding["scope"] == [native] and
                  binding["input"] == marker and binding["schedule"] == evidence.digest({str(native): days}) and
                  binding["chunk_days"] == 4 and binding["format"] == "NATIVE_SHARED_COMPACT_V1",
                  "EXACT_OWNER_OUTPUT_AND_TARGET_BINDING")
    inner_ref, = ready["natives"]
    inner = document(evidence, inner_ref)
    evidence.need(Path(inner_ref["path"]) == folder / "READY.json" and inner["binding"] == binding and
                  inner["keys"] == expected, "EXACT_INNER_READY")
    states = Counter()
    coord = folder / "coordinate_window.parquet"
    sources = folder / "source_frame"
    frame = read(sources / "window_manifest.json")
    boundary = read(sources / "BOUNDARY.json")
    source_data = evidence.pin(sources / "window.parquet")
    evidence.need(frame["binding"] == binding | {"native": native, "end": days[-1]} and
                  {k: source_data[k] for k in ("bytes", "sha256")} == frame["parquet"] and
                  boundary["boundary"]["native_id"] == native and
                  boundary["boundary"]["qualification_target_sha256"] == binding["schedule"] and
                  boundary["boundary"]["verified_frame_set_sha256"] == evidence.digest(boundary["windows"]),
                  "SOURCE_FRAME_OR_QUALIFICATION_DRIFT")
    offsets = reversed(range(0, len(days), 4))
    for offset, ref in zip(offsets, inner["blocks"], strict=True):
        block = folder / f"block_{offset:03d}"
        got = document(evidence, ref)
        slots = days[offset:offset + 4]
        evidence.need(Path(ref["path"]) == block / "COMMIT.json" and got["native"] == native and
                      got["dates"] == slots and got["keys"] == 316 * len(slots) and got["binding"] == binding and
                      got["canonical"] and got["tables"] and Path(got["window"]["path"]) == coord and
                      checked(evidence, got["window"]) == coord, "ORDERED_316_GRID_OR_COMMIT_DRIFT")
        for table in got["tables"].values():
            evidence.need(checked(evidence, table).parent == block, "MIXED_BLOCK_OWNER")
        states.update(got["states"])
    evidence.need(dict(states) == inner["states"] == ready["states"] and sum(states.values()) == expected,
                  "COMPLETE_OWNER_STATE_COUNTS")
    return dict(states), len(inner["blocks"]), source_data


def isolated(evidence, native, owner, days, samples, formal_edition):
    prefix = owner / "PREFLIGHT.json"
    manifest = read(prefix)
    evidence.need(manifest["scope"] == SCOPE and manifest["native"] == native and days == manifest["target_days"] and
                  manifest["component_keys"] == 316 * len(days) and
                  sorted(map(tuple, manifest["prespecified_keys"])) == samples,
                  "ISOLATED_OWNER_WRONG_TARGET_OR_SAMPLE_SET")
    for ref in manifest["original_controls"]:
        checked(evidence, ref)
    receipt_path = owner / "READBACK.json"
    receipt = read(receipt_path)
    record = receipt["record"]
    evidence.need(record["native"] == native and record["keys"] == 316 * len(days) and
                  record["samples"] == len(samples) and sorted(map(tuple, receipt["sampled_keys"])) == samples and
                  receipt["structure_differences"] == receipt["numeric_differences"] == 0 and
                  receipt["original_native_check_status_preserved"] is True,
                  "MISSING_FULL_STRUCTURE_OR_FROZEN_SAMPLE_COVERAGE")
    checked(evidence, receipt["checker_code"])
    check_main = owner.parent / "check_wave3.py"
    _, checked_run = phase(evidence, owner / "native" / f"{native}_isolated_check", "check", [str(check_main), str(native)])
    output = owner / "runs" / str(native)
    terminal_records = []
    for i, path in enumerate(sorted((owner / "segments").glob(f"{native}_segment*.json")), 1):
        task = f"{native}_segment{i:03d}"
        evidence.need(path.name == task + ".json", "NONCONTIGUOUS_COMPUTE_PHASES")
        pid, proof = phase(evidence, owner / "native" / task, "compute", [str(owner / "recover.py"), "compute", task])
        result = read(path)
        evidence.need(result["pid"] == pid and result["native"] == native and result["effects"] is False and
                      result["result"]["published"] <= 12, "SEGMENT_OUTPUT_NOT_OWN_NATIVE_PID")
        terminal_records.append(proof | {"result": evidence.pin(path)})
    evidence.need(bool(terminal_records) and result["result"]["complete"] is True and
                  result["result"]["ready"] == record["ready"], "NO_SUCCESSFUL_FINAL_OWNED_COMPUTE")
    if native == VERSIONED:
        return superseded(evidence, formal_edition, record, days, checked_run, terminal_records)
    states, blocks, source = commits(evidence, output, native, days, record["ready"], manifest["production_binding"])
    evidence.need(states == receipt["states"] and source == receipt["source_frame"], "CHECKED_OUTPUT_SOURCE_OR_STATES_DRIFT")
    return {
        "native": native, "owner": str(owner), "ready": record["ready"], "keys": record["keys"],
        "blocks": blocks, "states": states, "frozen_samples": samples, "supplement_samples": 0,
        "receipt": evidence.pin(receipt_path), "source_manifest": evidence.pin(prefix), "check": checked_run,
        "compute": terminal_records,
    }


def superseded(evidence, current, original, days, check_run, compute):
    adopted = read(ADOPTED)
    posted = document(evidence, adopted["first"])
    replay = document(evidence, adopted["replay"])
    evidence.need(adopted["status"] == "PASS_TECH265_VERSIONED_SECURITY_YEAR_FORMAL" and
                  posted["official_write"] is True and replay["added"] == [] and
                  posted["axis"]["accepted_security_years"][current["security_year"]] ==
                  replay["axis"]["accepted_security_years"][current["security_year"]] == current and
                  current["legacy_ready"] == original["ready"] and current["scope_id"] == SCOPE and
                  current["native"] == VERSIONED and current["dates_sha256"] == evidence.digest(days) and
                  current["original_fixed_numeric"] == 0 and current["direct_std_samples"] == 252 and
                  current["version"] == "PRICE265_STD5_CONSTANT_WINDOW_NATIVE_YEAR_CANDIDATE_V3",
                  "UNADMITTED_OR_DRIFTED_VERSIONED_OWNER")
    for ref in (current["legacy_ready"], current["intake"], current["original_source"]["historical_issue"],
                adopted["independent_oracle"]):
        checked(evidence, ref)
    active = current["active_ready"]
    output = Path(active["path"]).parent
    evidence.need(output == TECH / "wave9/std5_full_year_candidate_v3/outputs/native_year", "WRONG_ACTIVE_VERSION_OWNER")
    ready = document(evidence, active)
    states, blocks, source = commits(evidence, output, VERSIONED, days, active, ready["binding"]["input"])
    verified = current["verified_output"]
    evidence.need(states == verified["states"] and blocks == verified["blocks"] and
                  source in verified["source_frame"] and verified["verified_std"] == 252, "ACTIVE_EDITION_OUTPUT_DRIFT")
    return {
        "native": VERSIONED, "owner": str(output), "ready": active, "keys": original["keys"], "blocks": blocks,
        "states": states, "frozen_samples": [], "supplement_samples": 252, "receipt": evidence.pin(ADOPTED),
        "historical_check": check_run, "historical_compute": compute, "historical_ready": original["ready"],
    }


def validate_membership(evidence, days, selected):
    ids = [record["native"] for record in selected]
    outputs = [record["ready"]["path"] for record in selected]
    evidence.need(len(set(ids)) == len(ids) == len(set(outputs)), "DUPLICATE_NATIVE_OR_ACTIVE_OUTPUT")
    evidence.need(set(ids) <= set(days), "FOREIGN_NATIVE_IN_BUCKET")
    return sorted(set(days) - set(ids))


def calculate():
    evidence, context, partition, days, declared = frozen()
    official_scopes, current, official_refs = official_view(evidence)
    selected, rejected, staged = [], [], []
    for native, parent in sorted(OWNERS.items()):
        try:
            if parent == ORIGINAL:
                record = evidence.verify_native(read(PLAN)["scope"], native, context)
                selected.append(record | {
                    "owner": str(ORIGINAL), "frozen_samples": declared[native], "supplement_samples": 0,
                    "states": evidence.original.doc(record["ready"])["states"],
                })
                continue
            owner = parent / f"2010_03_{native}"
            if not (owner / "READBACK.json").is_file():
                if (owner / "PREFLIGHT.json").is_file():
                    staged.append({"native": native, "manifest": evidence.pin(owner / "PREFLIGHT.json")})
                continue
            selected.append(isolated(evidence, native, owner, days[native], declared[native], current))
        except (ValueError, TypeError, KeyError, OSError, AssertionError) as error:
            rejected.append({"native": native, "reason": repr(error)})
    extra = []
    for p in TECH.glob("wave[0-9]*/2010_03_*/READBACK.json"):
        native = int(p.parent.name.rsplit("_", 1)[1])
        if OWNERS.get(native) != p.parent.parent:
            extra.append({"native": native, "receipt": evidence.pin(p)})
    missing = validate_membership(evidence, days, selected)
    census = {str(n): {"keys": 316 * len(d), "days": len(d), "frozen_samples": len(declared[n])} for n, d in days.items()}
    accepted_cases = {tuple(key) for r in selected for key in r["frozen_samples"]}
    exact_cases = {tuple(key) for keys in declared.values() for key in keys}
    total_keys = sum(r["keys"] for r in selected)
    states = Counter()
    for r in selected:
        states.update(r["states"])
    evidence.need(sum(states.values()) == total_keys and accepted_cases <= exact_cases, "INVALID_ADMISSION_SUBTOTAL")
    return {
        "status": "WAITING_FULL_BUCKETYEAR_INCOMPLETE" if missing or rejected or extra else "PRIVATE_COMPLETE_PROOF_PENDING_CONTROLLER",
        "scope_id": SCOPE, "frozen_partition": partition, "frozen_scope_sha256": evidence.digest(partition),
        "scope_target_counts": census, "candidate_owner_count": len(selected), "candidate_keys": total_keys,
        "candidate_frozen_samples": len(accepted_cases), "frozen_samples": len(exact_cases),
        "supplement_samples_outside_frozen_count": sum(r["supplement_samples"] for r in selected),
        "candidate_states": dict(states), "missing_natives": missing,
        "missing_keys": sum(census[str(n)]["keys"] for n in missing),
        "missing_frozen_samples": [list(k) for k in sorted(exact_cases - accepted_cases)],
        "rejected_evidence": rejected, "staged_without_check": staged, "unexpected_parallel_owners": extra,
        "verified_candidate_owners": selected, "official_control_refs": official_refs,
        "already_official_bucket": SCOPE in official_scopes, "formal_bucket_credit_increment": 0,
        "production_lock_access": False, "formula_calls": 0,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--receipt", action="store_true", help="Create a private result once")
    args = parser.parse_args()
    result = calculate()
    if args.receipt:
        with (HERE / "RESULT.json").open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    print(json.dumps({k: result[k] for k in ("status", "candidate_owner_count", "candidate_keys", "candidate_frozen_samples",
                                            "missing_natives", "missing_keys", "rejected_evidence", "unexpected_parallel_owners",
                                            "formal_bucket_credit_increment")}, ensure_ascii=False))


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    main()
