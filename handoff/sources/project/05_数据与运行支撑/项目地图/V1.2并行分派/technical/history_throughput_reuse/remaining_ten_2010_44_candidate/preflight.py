"""Inventory ten original TECH265 seats and prepare two exact, unlaunched jobs."""
import ast
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parent / "198060_cold_resume_candidate")]
import audit44 as frozen
from read_only_b_pilot import guard
from recover import observe_operator, real_operator_probe

PY = frozen.PROJECT / ".venv-qlib/bin/python"
PAIR = (198188, 198252)
KEYS = 79632


def kernel(prep, annual):
    guard(annual)
    reference = next(r for r in prep["code_pins"] if r["path"].endswith("price265_full_native_adapter_v1/entry.py"))
    path = Path(reference["path"])
    frozen.need(frozen.pin(path) == reference, "FROZEN_B_SOURCE_DRIFT")
    sys.path[:0] = [str(path.parent), str(path.parents[2] / "tech265_capacity_checkpoint_wire_v2")]
    import entry
    from wire_book import WireBook
    return reference, path, entry, WireBook


def basis_only():
    _, prep, annual, _ = frozen.read_sides()
    reference, _, entry, _ = kernel(prep, annual)
    _, req, _, _, _, _, _, _, _, targets = entry.basis()
    for native in PAIR:
        row = prep["source_map"][str(native)]
        frozen.need(targets[native] == row["dates"] and req["input_manifest_sha256"] == row["expected_binding"]["input"],
                    "RUNTIME_METADATA_MUST_BIND_EXACT_FROZEN_SOURCE")
    original_a = frozen.PROD / "recover.py"
    loader = spec_from_file_location("_frozen_44_native_A", original_a)
    a_entry = module_from_spec(loader)
    loader.loader.exec_module(a_entry)
    release = a_entry.verify()
    frozen.need(release["status"] == "BOUNDED_ORIGINAL_KERNEL_SEGMENTS_NOT_FULL44_ACCEPTANCE"
                and release["per_segment_rss"] == 1 << 30 and release["max_new_blocks"] == 12,
                "EXACT_BOUNDED_ORIGINAL_A_ENTRY")
    op = real_operator_probe({"migration": observe_operator()})
    return {"status": "ORIGINAL_RUNTIME_METADATA_BASIS_AND_OPERATOR_PASS", "kernel": reference,
            "original_A_entry": frozen.pin(original_a),
            "original_bounded_A_release": frozen.pin(frozen.PROD / "EXECUTION_RELEASE.json"),
            "operator_probe": op, "formula_calls": 0, "prepared_price_opens": 0}


def original_b(native):
    _, prep, annual, samples = frozen.read_sides()
    frozen.need(native in PAIR, "ONLY_THE_STAGED_PAIR")
    sample = [row for row in samples if row["key"][1] == f"SHARADAR:{native}"]
    source = prep["source_map"][str(native)]
    product = frozen.readiness(source, annual["native_schedule"][str(native)], sample)
    frozen.need(product["status"] == "READY_FOR_ORIGINAL_B_ONLY" and product["committed_keys"] == KEYS
                and not sample and len(product["a_phases"]) == 6, "WAIT_EXACT_SIX_NATIVE_A_WAITS_AND_READY")
    reference, path, entry, wire = kernel(prep, annual)
    code = path.read_text()
    node = next(n for n in ast.parse(code).body if isinstance(n, ast.FunctionDef) and n.name == "check_product")
    body = ast.get_source_segment(code, node)
    rule = "    wanted=16 if len(targets)==1 else 56"
    frozen.need(body.count(rule) == 1, "ONLY_ORIGINAL_B_SAMPLE_PROJECTION")
    projected = body.replace(rule, "    need(samples.keys() == set(), 'EXACT_ORIGINAL_ZERO_SAMPLE_PROJECTION')\n    wanted=0")
    namespace = vars(entry) | {"Book": wire}
    exec(compile(projected, str(path), "exec"), namespace)
    base, req, spec, _, _, oracle, stc, _, checker, targets = entry.basis()
    frozen.need(targets[native] == source["dates"], "ORIGINAL_B_EXACT_TARGET")
    result = namespace["check_product"](base, req | {"target_sha256": source["expected_binding"]["schedule"], "chunk_days": 4},
                                         spec, oracle, stc, checker, {native: targets[native]}, Path(product["root"]))
    frozen.need(result == {"structure": {"mode": "full", "checked": KEYS, "expected": KEYS, "differences": 0},
                           "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}},
                "NATIVE_B_STRUCTURE_OR_CONTRACT_FAILED")
    frozen.exact(product["ready"])
    return {"status": "ORIGINAL_B_STRUCTURAL_AND_CONTRACT_READBACK", "result": result, "native": native,
            "original_b": reference, "ready": product["ready"], "a_phases": product["a_phases"],
            "formal_credit": 0, "opened_price_parts": 0, "production_lock_opened": False}


def receipts(ids):
    folder = frozen.PROJECT / "05_数据与运行支撑/项目地图"
    cmd = ["rg", "--files", str(frozen.FACTOR), str(folder), "-g", "READY.json", "-g", "COMMIT.json",
           "-g", "check.exit.json", "-g", "compute.exit.json"]
    process = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=25)
    exact_id = re.compile(r"(?:^|/)(" + "|".join(map(str, ids)) + r")(?:_|/)")
    found = {native: [] for native in ids}
    for item in process.stdout.splitlines():
        match = exact_id.search(item)
        if match:
            found[int(match[1])].append(Path(item))
    return found


def neighboring_results(native, items, source):
    rows = []
    for path in sorted(items):
        ref, doc = frozen.load(path)
        if path.name == "COMMIT.json":
            if doc.get("native") != native or not doc.get("dates"):
                continue
            rows.append({"kind": "A_COMMIT", "ref": ref, "dates": doc["dates"], "binding": doc["binding"],
                         "matches_2010": doc["binding"] == source["expected_binding"]
                         and set(doc["dates"]) <= set(source["dates"])})
        elif path.name == "READY.json":
            rows.append({"kind": "READY", "ref": ref, "keys": doc.get("keys"), "binding": doc.get("binding"),
                         "matches_2010": doc.get("binding") == source["expected_binding"]})
        else:
            rows.append({"kind": path.name, "ref": ref, "exit": doc.get("native_exit"),
                         "genuine_wait": doc.get("source") == "OWN_SUBPROCESS_WAIT",
                         "peak_sampled_rss": doc.get("peak_sampled_rss")})
    return rows


def command(args):
    args = list(map(str, args))
    result = subprocess.run(args, capture_output=True, text=True, cwd=frozen.PROJECT, timeout=35)
    return {"argv": args, "exit": result.returncode, "stderr": result.stderr.strip(), "stdout": result.stdout.strip()}


def capacity():
    ref, native = frozen.load(HERE.parent / "RECENT_NATIVE_TIMES.json")
    for row in native["runs"]:
        for key in ("parent_launch", "parent_wait", "native_result", "supplement"):
            frozen.exact(row[key])
    return {"existing_two_process_native_benchmarks": ref,
            "prior_two_tree_peaks_bytes": [row["aggregate_worker_tree_sampled_rss_bytes"] for row in native["runs"]],
            "prior_two_parent_elapsed_seconds": [row["elapsed_native_parent_seconds"] for row in native["runs"]],
            "fixed_pair_bound": {"workers": 2, "threads_total": 4, "child_rss_cap_total_bytes": 2 << 30,
                                 "output_caps_total_bytes": 512 << 20, "reserved_free_disk_bytes": 8 << 30},
            "host_observed_read_only": {"cpu_cores": command(["sysctl", "-n", "hw.ncpu"])["stdout"],
                                         "physical_bytes": command(["sysctl", "-n", "hw.memsize"])["stdout"],
                                         "memory_pressure": command(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])["stdout"],
                                         "swap": command(["sysctl", "-n", "vm.swapusage"])["stdout"],
                                         "memory_sample": command(["memory_pressure", "-Q"])["stdout"],
                                         "available_disk_bytes": shutil.disk_usage(frozen.PROJECT).free},
            "launch_precondition": "Root must reread resource headroom and genuine production handoff; "
                                   "this observation conveys neither an owner slot nor a duration estimate."}


def inventory():
    start = datetime.now(timezone.utc).isoformat()
    old_ref, old = frozen.load(HERE.parent / "AUDIT44.json")
    prep_ref, prep, annual, samples = frozen.read_sides()
    frozen.need(old["original_plan"] == prep_ref, "PRIOR_CENSUS_USED_A_DIFFERENT_PLAN")
    natives = [row["native"] for row in old["still_incomplete"] if row["status"] == "UNSTARTED"]
    frozen.need(len(natives) == 10 and natives[:2] == list(PAIR), "NOT_THE_ORIGINAL_TEN_OR_FIRST_TWO")
    pit, authority = map(frozen.exact, (prep["original_scope_refs"][3], prep["original_scope_refs"][0]))
    paths = receipts(natives)
    support = Path(prep["market_part_refs"][0]["path"]).parent.parent
    manifest_ref, manifest = frozen.load(support / "INPUT_DATA_MANIFEST.json")
    complete = frozen.exact(manifest["input_complete"])
    contract_ref, contract = frozen.load(support / "input_contract.json")
    census_ref, census = frozen.load(support / "native_census.json")
    source_counts = {row["native"]: row["counts"] for row in census["rows"]}
    frozen.need(prep["market_part_refs"] == annual["real_prepared_parts"]
                and all(Path(part["path"]).stat().st_size == part["bytes"] for part in prep["market_part_refs"]),
                "EXACT_EXISTING_D74_PART_EXTENTS")
    result = {}
    for native in natives:
        source, limit = prep["source_map"][str(native)], annual["native_schedule"][str(native)]
        own = [row for row in samples if row["key"][1] == f"SHARADAR:{native}"]
        state = frozen.readiness(source, limit, own)
        dates = source["dates"]
        frozen.need(state["status"] == "UNSTARTED" and not own and dates == limit["days"]
                    and dates == pit["targets"][str(native)] and len(dates) == len(set(dates)) == 252
                    and dates[0] == "2010-01-04" and dates[-1] == "2010-12-31" and source["keys"] == KEYS
                    and native not in complete["native_coverage_unresolved"] and source_counts[native],
                    "FROZEN_DATES_OR_QUALIFICATION_OR_SAMPLE_DRIFT")
        candidates = neighboring_results(native, paths[native], source)
        frozen.need(not any(row.get("matches_2010") for row in candidates), "2010_OUTPUT_DISCOVERED_NEEDS_NEW_REVIEW")
        years = sorted({date[:4] for item in candidates for date in item.get("dates", ())})
        result[str(native)] = {"frozen_status": state, "date_count": 252, "original_B_samples": len(own),
                               "date_span": [dates[0], dates[-1]], "native_binding": source["expected_binding"],
                               "calendar_sha256": sha256(json.dumps(dates, separators=(",", ":")).encode()).hexdigest(),
                               "exclusive_output_owner": source["output_root"], "source_native_census": source_counts[native],
                               "nonmatching_counts_by_kind": dict(Counter(v["kind"] for v in candidates)),
                               "nonmatching_years": years, "nonmatching_receipts": candidates,
                               "reuse_2010_A_or_B_count": 0}
    adapter = command([PY, "-B", frozen.PREP / "adapter.py", "preflight"])
    basis = command([PY, "-I", "-B", HERE / "preflight.py", "basis-read-only"])
    frozen.need(adapter["exit"] == basis["exit"] == 0, (adapter, basis))
    pair = {}
    for native in PAIR:
        denied = command([PY, "-I", "-B", HERE / "preflight.py", "b-readonly-after-a", native])
        frozen.need(denied["exit"] == 75 and denied["stdout"] == "WAIT_EXACT_SIX_NATIVE_A_WAITS_AND_READY", denied)
        pair[str(native)] = {
            "new_block_count_by_segment": [12, 12, 12, 12, 12, 3],
            "A_native_argv_only_under_original_moderator_scheduler_slot": [
                [str(PY), "-B", "-u", str(frozen.PROD / "recover.py"), "compute", f"{native}_segment{i:03}"]
                for i in range(1, 7)],
            "B_argv_after_actual_A_ready": denied["argv"], "actual_B_predecessor_refusal": denied,
            "original_per_native_budget": prep["source_map"][str(native)]["budget"],
            "exclusive_output_owner": result[str(native)]["exclusive_output_owner"],
            "B_coverage": "Full 79,632 structural and contract keys, zero prespecified numeric samples."}
    coverage_ref, coverage = frozen.load(frozen.COVERAGE)
    stats_ref, stats = frozen.load(HERE.parent / "STATISTICS_READY.json")
    scope = {str(n) for n in natives}
    counts = [{k: row[k] for k in ("native", "year", "keys")} for row in coverage["computed_rows"] if str(row["native"]) in scope]
    frozen.need(all(int(row["year"]) != 2010 for row in counts)
                and not scope.intersection(str(row["native"]) for row in stats["rows"]),
                "LATEST_REPORT_PUBLISHED_2010_FOR_TEN")
    return {"status": "TEN_UNSTARTED_NO_IDENTICAL_2010_REUSE_TWO_READY_FOR_MANAGED_SLOT",
            "verified_from": start, "observed_last": datetime.now(timezone.utc).isoformat(),
            "frozen_plan": prep_ref, "initial_scope_audit": old_ref,
            "latest_unified_report": {"ref": coverage_ref, "matching_natives_other_years": counts},
            "private_B_verified_32": {"ref": stats_ref, "totals": stats["totals"], "formal_credit": stats["formal_credit"]},
            "ten_total_planned_keys": len(natives) * KEYS, "ten": result, "pair": pair,
            "native_original_preflights": {"adapter": adapter, "runtime": basis},
            "point_in_time_and_scope": {"authority": prep["original_scope_refs"][0], "eligibility": prep["original_scope_refs"][3],
                                         "allowed_purpose": authority["allowed_purpose"], "stage": authority["stage"],
                                         "efficacy_authorized": authority["efficacy_authorized"],
                                         "D74_manifest": manifest_ref, "D74_complete": manifest["input_complete"],
                                         "D74_input_contract": contract_ref, "D74_census": census_ref,
                                         "strict_PIT_claim": complete["strict_PIT_claim"], "consumer_certified": complete["consumer_certified"],
                                         "actual_available_at": contract["actual_available_at"], "actual_published_at": contract["actual_published_at"],
                                         "assumed_model_id": contract["assumed_model_id"],
                                         "prepared_parts_stat_only": len(prep["market_part_refs"]),
                                         "prepared_parts_bytes": sum(v["bytes"] for v in prep["market_part_refs"])},
            "capacity": capacity(), "formal_credit": 0, "production_started": False,
            "production_lock_opened": False, "price_payload_reads": 0}


if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["read-only"]:
        report = inventory()
        (HERE / "RESULT.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(report["status"])
    elif args == ["basis-read-only"]:
        print(json.dumps(basis_only()))
    elif len(args) == 2 and args[0] == "b-readonly-after-a":
        try:
            print(json.dumps(original_b(int(args[1]))))
        except ValueError as error:
            if str(error) != "WAIT_EXACT_SIX_NATIVE_A_WAITS_AND_READY":
                raise
            print(error)
            raise SystemExit(75) from None
    else:
        raise SystemExit("expected read-only, basis-read-only or b-readonly-after-a NATIVE")
