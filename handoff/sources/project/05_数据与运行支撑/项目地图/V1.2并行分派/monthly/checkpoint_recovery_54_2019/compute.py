"""Produce only missing A92 blocks in a new candidate namespace."""
import ast
import importlib.util
import json
from datetime import datetime
import os
from pathlib import Path
import shutil
import sys
import time

HERE = Path(__file__).resolve().parent
import audit as frozen

frozen.HERE = HERE
frozen.CAP = 2 << 30
TAGS = frozen.TAGS


def candidate_dispatch(runner, launcher_ref, retained_identity, work):
    """Retain A92's implementation and full identity, scheduling only the missing blocks."""
    path = Path(launcher_ref["path"])
    source = frozen.read(path, launcher_ref).decode()
    function, = [item for item in ast.parse(source).body
                 if isinstance(item, ast.FunctionDef) and item.name == "run_phase"]
    code = ast.get_source_segment(source, function)
    identity_gate = "    d0=root/('baseline' if phase=='baseline' else 'committed')"
    dispatch_gate = "            final=d0/tag\n"
    frozen.need(code.count(identity_gate) == code.count(dispatch_gate) == 1, "FROZEN_A92_DISPATCH_POINTS")
    code = code.replace(identity_gate, '''    need(phase == 'baseline' and identity == RETAINED_CALCULATION_ID,
         'CANDIDATE_MUST_REPRODUCE_RETAINED_CALCULATION_IDENTITY')
''' + identity_gate).replace(dispatch_gate, '''            if tag not in MISSING_BLOCKS:
                continue
''' + dispatch_gate)
    adapter = work / "a92_candidate_dispatch.py"
    with adapter.open("x") as handle:
        handle.write(code + "\n")
    values = vars(runner) | {
        "MISSING_BLOCKS": frozenset(TAGS), "RETAINED_CALCULATION_ID": retained_identity,
    }
    exec(compile(code, str(adapter), "exec"), values)
    return values["run_phase"], frozen.pin(adapter)


def main():
    work = HERE / sys.argv[1]
    frozen.need(work.parent == HERE and not work.exists(), "NEW_PRIVATE_COMPUTE_ATTEMPT")
    work.mkdir()
    output = work / "new_output"

    def audit(event, args):
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(output) and path.suffix == ".parquet":
                frozen.ALLOW_BODY.add(path)
        frozen.audit(event, args)

    sys.addaudithook(audit)
    started = datetime.now().astimezone().isoformat()
    timer = time.monotonic()
    actual_windows, allowed_windows = [], {}
    try:
        preflight = frozen.doc(HERE / "PREFLIGHT.json")
        frozen.need(preflight["status"] == "FROZEN_READSET_COVERS_EXACT_MISSING_BLOCKS",
                    "MISSING_PREFLIGHT_READ_SCOPE")
        case = preflight["case"]
        resolved = frozen.load_originals(case)
        _, controls, _, _, old, policy, selected, job, plan, prepared, provenance = resolved
        old_commits = {tag: frozen.checked(ref) for tag, ref in case["parts"].items()}
        old_identity, = {c["identity"] for c in old_commits.values()}
        missing = {f"H2_{n['sequence']:02d}": n for n in plan["phase_keys"]["H2"]["microbatches"]
                   if f"H2_{n['sequence']:02d}" not in old_commits}
        frozen.need(tuple(sorted(missing)) == TAGS and len(old_commits) == 14
                    and {k: n["keys"] for k, n in missing.items()} == preflight["missing_parts"],
                    "EXACT_FROZEN_MISSING_SUFFIX")
        record_pin = policy["code"]["wave"]
        wave = controls.module("_candidate_original_wave", Path(record_pin["path"]), record_pin)
        _, adapter, _ = wave.components()
        _, runner = adapter.common()
        frozen.need(runner.LAUNCHER_SHA == policy["code"]["launcher"]["sha256"]
                    and runner.RUNTIME_SHA == policy["code"]["runtime"]["sha256"]
                    and runner.AXIS_CODE_SHA == policy["code"]["axis"]["sha256"]
                    and runner.RSS_CAP == frozen.CAP
                    and runner.VERIFIER_SHA == policy["code"]["guard"]["sha256"],
                    "A92_PINNED_EXECUTION_VERSIONS")
        frozen.need(shutil.disk_usage(work).free >= runner.CAP["disk"] + runner.OWNED_OUTPUT_CAP,
                    "ORIGINAL_COMPUTE_DISK_RESERVE")
        runner.pa.set_cpu_count(2)
        runner.pa.set_io_thread_count(2)
        caps = runner.native_endpoints(plan["exact_scope"])
        owners = {n for node in missing.values() for n in node["native_ids"]}
        idx = frozen.checked(case["prep_index"])
        files = {ref["path"]: ref for ref in provenance["prepared_part_pins"]}
        for native in sorted(owners):
            for window in idx["observations"].get(str(native), {"windows": []})["windows"]:
                if window["day_start"] <= caps[native]:
                    key = (window["path"], window["cache_row_group"])
                    frozen.need(key not in allowed_windows and key[0] in files
                                and window["part_sha256"] == files[key[0]]["sha256"], "FROZEN_WINDOW_OWNERSHIP")
                    allowed_windows[key] = native, window["hash"]
        established = {(window["path"], window["cache_rg"]): (window["native"], window["sha256"])
                       for window in preflight["approved_windows"]}
        frozen.need(allowed_windows == established and bool(allowed_windows)
                    and {str(n): caps[n] for n in owners} == preflight["approved_caps"],
                    "EXACT_APPROVED_WINDOWS_AND_NATIVE_CAPS")
        frozen.ALLOW_BODY.update(Path(path) for path, _ in allowed_windows)
        frozen.ALLOW_BODY.update(Path(p["path"]) for p in provenance["calendar_and_ff_reference_pins"].values())
        dispatch, dispatch_pin = candidate_dispatch(runner, policy["code"]["launcher"], old_identity, work)
        old_plan_ref = case["plan"]
        release = dict(prepared_manifest=prepared, batch_plan=old_plan_ref,
                       independent_input_acceptance_sha256=selected["input_acceptance"]["sha256"],
                       independent_expectations_sha256=selected["expected_ready"]["sha256"])
        lifecycle_ref, = [ref for ref in frozen.checked(provenance["runtime_code_release"])["pins"]
                          if Path(ref["path"]).name == "lifecycle.py"]
        lifecycle = controls.module("_candidate_original_gc", Path(lifecycle_ref["path"]), lifecycle_ref)
        events = []
        lifecycle_binding = lifecycle.install(runner, events)
        frozen.record(work / "STARTED.json", dict(
            status="PRIVATE_MISSING_BLOCKS_STARTED", scope=frozen.SID, started_local=started,
            pid=os.getpid(), original_scope=case["scope_ref"], original_plan=old_plan_ref,
            original_logical_id_reference=old["identity"], original_a92_calculation_id_reference=old_identity,
            result_dir=str(output), candidate_driver=frozen.pin(Path(__file__)),
            candidate_dispatch=dispatch_pin, original_launcher=policy["code"]["launcher"],
            lifecycle=lifecycle_ref, original_work_resource=provenance["resource"]["compute"],
            missing=missing, authorized_cache_parts=[files[p] for p in sorted({p for p, _ in allowed_windows})],
            authorized_native_groups=[dict(path=path, cache_rg=group, native=native, sha256=digest)
                                      for (path, group), (native, digest) in sorted(allowed_windows.items())],
        ))

        def persist(path, raw):
            frozen.need(path.is_relative_to(output) and len(raw) + 4096 <= runner.local_room(output),
                        "PRIVATE_A92_WRITE_AND_OUTPUT_BUDGET")
            runner.publish(path, raw)

        # Preserve the original function globals, changing only the local publisher
        # to the same bounded publisher pattern used by annual.produce.
        runner.persist = persist
        dispatch.__globals__["persist"] = persist
        rx = runner.Inputs()
        rx.register({runner.A73 / "prepare_bucket.py": runner.PREPARE_SHA})
        prepared_paths = set()
        progress = {"stage": "bind_missing_only"}
        with runner.exclusive(output):
            trace, totals = runner.observe_io(rx, output, True, prepared_paths)
            with runner.ExitStack() as stack, runner.record_run_failure(
                output, "baseline", True, trace, progress, rx, totals
            ):
                _, c, p, _, _, schema = runner.frozen_context(rx)
                engine = runner.calculation_engine(rx, "REAL")
                frozen.need(set(engine.catalog) == set(plan["exact_scope"]["source_ids"]), "SAME_FORMULA_CATALOG")
                cache, sessions, refs, geo, ns, parent = runner.real_packet(
                    rx, release, plan["exact_scope"], c, p, schema, engine, prepared_paths)
                stack.callback(runner.close_cache, cache)
                progress["cache"] = cache
                get_original = cache.native

                def native(owner, cap):
                    frozen.need(owner in owners and cap == caps[owner], "ONLY_MISSING_NATIVE_PREFIX")
                    return get_original(owner, cap)

                cache.native = native
                note = dispatch(output, "baseline", rx, engine, plan, cache, sessions, refs, geo, ns, parent, progress)
                actual_windows = note["owned_native_events"]
        keyed = {(r["path"], r["cache_rg"]): r["logical_hash"] for r in actual_windows}
        frozen.need(keyed == {k: v[1] for k, v in allowed_windows.items()}
                    and len(keyed) == len(actual_windows), "NO_MISSING_OR_EXTRA_NATIVE_INPUT_GROUP")
        frozen.need(note["original_quote_opens"] == 0 and note["identity"] == old_identity
                    and note["counts"]["new_keys"] == frozen.NEW_KEYS and note["counts"].get("skipped_existing_keys", 0) == 0
                    and note["counts"]["engine_native_calls"] == len(owners) == 10
                    and len(events) == len(owners) and all(e["completed"] for e in events), "REAL_COMPUTE_EXACT_SUFFIX")
        frozen.need({p.name for p in (output / "baseline").iterdir()} == set(TAGS), "TWO_FRESH_COMMITS_ONLY")
        new_pins = [frozen.pin(output / "baseline" / tag / "commit.json") for tag in TAGS]
        frozen.need(note["peak_rss_bytes"] < frozen.CAP, "COMPUTE_RSS")
        runner.save(output / "CANDIDATE_OUTPUT.json", dict(
            status="PRIVATE_A92_TWO_BLOCKS_COMPUTED", scope=frozen.SID, source_plan=old_plan_ref,
            input_manifest=prepared, original_frozen_scope=case["scope_ref"], candidate_dispatch=dispatch_pin,
            calculation_identity=old_identity, new_commits=new_pins, original_commits=list(case["parts"].values()),
            original_commit_pins_rechecked_in_comparison=True, lifecycle=lifecycle_binding, lifecycle_events=events,
            nonce=work.name, invocation=frozen.pin(output / f'invocation_baseline_{note["pid"]}.json'),
            new_keys=frozen.NEW_KEYS, original_retained_keys=frozen.OLD_KEYS, formal_credit_delta=0,
            calculation_io=note, original_control_trace=trace, audited_control_bytes=totals["control"],
        ))
        print(json.dumps({"status": "PRIVATE_A92_TWO_BLOCKS_COMPUTED", "new_keys": frozen.NEW_KEYS}))
    finally:
        frozen.record(work / "RESOURCE.json", dict(
            pid=os.getpid(), elapsed_seconds=time.monotonic() - timer,
            peak_rss_bytes=frozen.peak(), cap_bytes=frozen.CAP, audited_open_counts=dict(frozen.READ_BODY),
            refused_open_paths=frozen.DENIED, allowed_windows=len(allowed_windows), read_windows=len(actual_windows),
            started_local=started, finished_local=datetime.now().astimezone().isoformat()))


if __name__ == "__main__":
    main()
