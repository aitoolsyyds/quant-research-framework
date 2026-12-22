"""Pinned local calculation adapters. Computation requires a once-adopted policy."""
from __future__ import annotations

import argparse
from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import shutil
import sys
from types import SimpleNamespace

from inventory import (
    ADOPTION, CTL, FISCAL, HERE, MONTH_RUNNER, MONTH_WAVE, NUM, PIPELINE, RUNS, STAGE,
    doc, metadata, payload_pin, read_ref, require, write_json,
)

POLICY_KEYS = {"schema_version", "stage", "efficacy_authorized", "execution_enabled",
               "adapter_controls", "month_inputs", "fiscal_pairs", "fiscal_reuse"}
SCOPE = re.compile(r"fiscal162\.20[0-9]{4}\.20[0-9]{4}|month61\.[0-6][0-9]\.20[0-9]{2}")


def config(path, digest, *, execution=False):
    pin, body = doc(path, digest)
    require(set(body) == POLICY_KEYS and type(body["schema_version"]) is int and
            body["schema_version"] == 1 and body["stage"] == STAGE and
            body["efficacy_authorized"] is False and type(body["execution_enabled"]) is bool,
            "calculation_policy_schema")
    if execution:
        require(body["execution_enabled"], "development_config_no_production")
    return pin, body


def module(name, path, control):
    require(control["path"] == str(path), "registered_loader_path")
    _, source = metadata(path, control)
    desc = spec_from_file_location(name, path)
    obj = module_from_spec(desc)
    sys.modules[name] = obj
    exec(compile(source, str(path), "exec"), vars(obj))
    return obj


def fiscal_context(policy, periods, *, execution=False):
    scopes = list(policy["fiscal_pairs"])
    if not execution:
        scopes.extend(v["pair"] for v in policy["fiscal_reuse"].values())
    require(periods == sorted(set(periods)) and len(periods) == 2 and
            periods in scopes, "fiscal_unregistered_scope")
    factory = module("_pipeline_d117", FISCAL / "factory.py", policy["adapter_controls"]["fiscal"])
    return factory.controls(periods)


def fiscal_run(policy_ref, policy, scope, out):
    batch, old, runtime, plans, _, frozen = fiscal_context(policy, scope.split(".")[1:], execution=True)
    require(not out.exists(), "existing_fiscal_output_preserved")
    require(shutil.disk_usage(out.parent).free >= old.CAPS["disk_reserve_bytes"] + old.CAPS["output_bytes"],
            "fiscal_disk_reserve")
    # Keep the frozen authorizer out of this new call path. One adopted policy and
    # D117's deterministic controls bind the actual D111 execution for every pair.
    # D111 receives the real policy pin. There is no per-batch controller document.
    authority = (policy_ref, {"independent_ready": frozen["independent_ready"],
                              "prepared_passes": 1, "prior": None}, policy_ref)
    clone = runtime.provider.d92.clone
    collect = clone(batch.collect_prior, HERE=out.parent)
    execute = clone(batch.real, HERE=out.parent, collect_prior=collect,
                    authorize=lambda *unused: authority)
    execute(SimpleNamespace(out=out), old, runtime, plans, None)
    readback = batch.inspect_run(old, runtime, plans, out, "REAL")
    result_ref, result = doc(out / "result.json")
    require(result["keys"] == frozen["calculation_plan"]["month_keys"] and
            result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923 and
            all(len(r["commits"]) == 64 and not r["pending"] and not r["uncommitted"]
                for r in readback.values()), "fiscal_incomplete_commits")
    write_json(out / "RESULT_READY.json", dict(schema_version=1,
               status="PRODUCED_AWAITING_INDEPENDENT_CHECK", policy=policy_ref,
               native_scope=scope, result=result_ref, commits=readback, effects=False))


def month_controls(policy, bucket, year, *, execution=False):
    selected = policy["month_inputs"].get(str(bucket))
    require(selected is not None and year in (
        selected["years"] if execution else set(selected["years"]) | set(selected["preflight_years"])),
        "monthly_input_and_oracle_unavailable")
    expected_paths = policy["adapter_controls"]
    wave = module("_pipeline_a104", MONTH_WAVE / "wave_run.py", expected_paths["month_wave"])
    _, adapter, _ = wave.components()
    source_controls, scheduled = adapter.frozen_schedule()
    _, runner = adapter.common()
    require(expected_paths["month_runner"]["path"] == str(MONTH_RUNNER / "thinrunner.py") and
            expected_paths["month_runner"]["sha256"] == runner.LAUNCHER_SHA, "month_runner_identity")
    bucket_config = source_controls[bucket]
    source = read_ref(bucket_config["readset"])
    annual = []
    for row in source["years"]:
        y = row["year"]
        bound = scheduled[bucket, y]
        require(bound["expected_key_sha256"] == row["full_key_sha256"], "month_oracle_key_binding")
        annual.append(dict(bucket=bucket, year=y, expected_keys=bound["expected_keys"],
                           expected_key_sha256=bound["expected_key_sha256"], oracle_anchor_count=row["sample_keys"],
                           oracle_anchor_sha256=row["sample_keys_sha256"],
                           release_template={"prepared_manifest": source["base_input_manifest"]}))
    wave.expectation(selected["expected_ready"], selected["input_acceptance"],
                     selected["oracle_scope"], bucket_config["readset"], annual, wave.source_contract())
    official = scheduled[bucket, year]
    require(official["overlay_keys"] == 0 and
            official["base_encoded_plus_decoded_upper_bytes"] <= runner.CAP["encoded_plus_arrow"],
            "monthly_overlay_or_budget_unresolved")
    return adapter, runner, official, source["base_input_manifest"], selected


def month_run(policy_ref, policy, scope, out):
    b, y = map(int, scope.split(".")[1:])
    adapter, runner, official, prepared, proof = month_controls(policy, b, y, execution=True)
    require(not out.exists() and shutil.disk_usage(out.parent).free >=
            runner.CAP["disk"] + runner.OWNED_OUTPUT_CAP, "month_output_or_disk")
    axis, _ = adapter.common()
    plan = axis.formal_plan(b, y, axis.authority())
    exact = plan["exact_scope"]
    require((exact["keys"], exact["canonical_keys_sha256"]) ==
            (official["expected_keys"], official["expected_key_sha256"]), "month_exact_scope")
    runner.staged_phase_axis(plan)
    # Preserve A92's path semantics and caps while storing exclusively under this
    # adapter's output root. The existing old process and old output are untouched.
    def persist(path, raw):
        require(path.is_relative_to(out) and len(raw) + 4096 <= runner.local_room(out),
                "month_owned_output_budget")
        runner.publish(path, raw)
    runner.persist = persist
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)
    with runner.exclusive(out):
        runner.save(out / "plan.json", plan)
        plan_ref = doc(out / "plan.json")[0]
        runner.save(out / "compute_binding.json", dict(policy=policy_ref, plan=plan_ref,
                    expected_ready=proof["expected_ready"], prepared_manifest=prepared, effects=False))
        rx = runner.Inputs()
        rx.register({runner.A73 / "prepare_bucket.py": runner.PREPARE_SHA})
        paths = set()
        trace, totals = runner.observe_io(rx, out, True, paths)
        progress = {"stage": "bind_context"}
        with runner.ExitStack() as stack, runner.record_run_failure(out, "baseline", True,
                                                                   trace, progress, rx, totals):
            _, c, p, _, _, schema = runner.frozen_context(rx)
            engine = runner.calculation_engine(rx, "REAL")
            require(set(exact["source_ids"]) == set(engine.catalog), "month_source_set")
            release = dict(prepared_manifest=prepared, batch_plan=plan_ref,
                           independent_input_acceptance_sha256=proof["input_acceptance"]["sha256"],
                           independent_expectations_sha256=proof["expected_ready"]["sha256"])
            cache, sessions, refs, geo, ns, parent = runner.real_packet(
                rx, release, exact, c, p, schema, engine, paths)
            stack.callback(runner.close_cache, cache)
            progress["cache"] = cache
            observed = runner.run_phase(out, "baseline", rx, engine, plan, cache, sessions,
                                        refs, geo, ns, parent, progress)
            commits = sorted(out.glob("**/commit.json"))
            require(len(commits) == sum(len(p["microbatches"]) for p in plan["phase_keys"].values()) and
                    sum(doc(p)[1]["keys"] for p in commits) == exact["keys"], "month_incomplete_commits")
            # This is only the producer manifest. Independent comparison is separate.
            runner.save(out / "RESULT_READY.json", dict(schema_version=1, policy=policy_ref,
                status="PRODUCED_AWAITING_INDEPENDENT_CHECK", native_scope=scope,
                key_count=exact["keys"], commits=[doc(p)[0] for p in commits], effects=False,
                input_io=observed, audited_control_bytes=totals["control"]))


def structural_reuse(review):
    """Verify producer commit closure and receipt identity with no value-body read."""
    acceptance = read_ref(review["acceptance"])
    terminal = read_ref(review["terminal"])
    ready = read_ref(review["ready"])
    require(acceptance["effects"] is False and acceptance["difference_count"] == 0 and
            acceptance["keys"] == review["keys"] and terminal["exit"] == 0 and
            (acceptance["status"].startswith("ACCEPTED_COMPLETE_MONTH") and
             acceptance["root_native_exit"] == 0 or
             acceptance["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES" and
             acceptance["independent_cases"] == 2916), "reuse_independent_scope")
    run = Path(review["run"])
    manifest = read_ref(ready["manifest"])
    require(manifest["members"]["terminal_receipt.json"] == review["terminal"], "reuse_terminal_binding")
    index = read_ref(ready["index"])
    readback = read_ref(ready["readback"])
    require(readback["terminal"] == terminal and readback["source_reads"]["unique_returned"] == 709
            and readback["source_reads"]["bytes"] == 350760923, "reuse_readback")
    period = review["period"]
    monthly = index["buckets"][period]
    require(len(monthly) == 64, "reuse_bucket_count")
    commits = []
    for b, record in enumerate(monthly):
        ref = record["commit"]
        require(Path(ref["path"]) == run / f"period={period}" / f"bucket={b:02}" / "commit.json",
                "reuse_commit_location")
        c = read_ref(ref)
        require(c["bucket"] == b and c["period"] == period and c["origin"] == "REAL" and
                c["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and
                c["keys"] == record["keys"] and sum(c["states"].values()) == c["keys"],
                "reuse_bucket_identity")
        current = [payload_pin(pin, Path(ref["path"]).parent) for pin in c["files"].values()]
        require(sorted(current, key=lambda pin: pin["path"]) == review["payload_stat"][str(b)], "reuse_payload_drift")
        commits.append(c)
    require(sum(c["keys"] for c in commits) == review["keys"] and
            sum(c["samples"] for c in commits) == 2916, "reuse_exact_census")
    return dict(period=period, keys=review["keys"], buckets=64, samples=2916,
                status="BOUND_ACCEPTED_COMMIT_STRUCTURE", value_body_opens=0,
                version_pins=[review["ready"], review["acceptance"], review["terminal"]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "compute", "reuse-preflight"))
    parser.add_argument("scope")
    parser.add_argument("policy", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("output", nargs="?", type=Path)
    args = parser.parse_args()
    require(sys.flags.optimize == 0 and args.policy.resolve() == args.policy and
            (args.policy.parent == HERE or args.policy.parent.parent == HERE), "policy_owned_path")
    ref, policy = config(args.policy, args.sha256, execution=args.mode == "compute")
    if args.mode == "reuse-preflight":
        require(args.scope in policy["fiscal_reuse"], "unregistered_reuse")
        print(json.dumps(structural_reuse(policy["fiscal_reuse"][args.scope]), ensure_ascii=False))
        return
    require(SCOPE.fullmatch(args.scope), "unregistered_task_shape")
    out = RUNS / args.scope
    if args.mode == "compute":
        require(args.output == out and out.resolve() == out, "scheduler_output_scope")
        require(os.environ.get("PIPELINE_TASK_ID") == args.scope and
                os.environ.get("PIPELINE_RUN_MODE") == "fresh" and
                bool(os.environ.get("PIPELINE_TASK_IDENTITY")), "scheduler_task_binding")
        RUNS.mkdir(exist_ok=True)
        action = fiscal_run if args.scope.startswith("fiscal162.") else month_run
        action(ref, policy, args.scope, out)
    elif args.scope.startswith("fiscal162."):
        _, _, _, plans, _, frozen = fiscal_context(policy, args.scope.split(".")[1:])
        print(json.dumps(dict(scope=args.scope, periods=list(plans),
            keys=frozen["calculation_plan"]["month_keys"], ready=frozen["independent_ready"],
            prepared_bytes=frozen["calculation_plan"]["read_once_prepared_bytes"],
            numeric_body_opens=0, effects=False), ensure_ascii=False))
    else:
        b, y = map(int, args.scope.split(".")[1:])
        _, _, plan, prepared, proof = month_controls(policy, b, y)
        print(json.dumps(dict(scope=args.scope, keys=plan["expected_keys"],
              manifest=prepared, proof=proof["expected_ready"], numeric_body_opens=0), ensure_ascii=False))


if __name__ == "__main__":
    main()
