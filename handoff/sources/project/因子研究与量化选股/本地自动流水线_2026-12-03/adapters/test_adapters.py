"""Local behavior checks. Only synthetic runs and frozen control metadata are used."""
from argparse import ArgumentParser
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import entry
from inventory import HERE, PYTHON, RUNS, doc, require, write_json


def cli(*argv):
    return subprocess.run([str(PYTHON), "-B", "-u", *map(str, argv)],
                          cwd=HERE, capture_output=True, text=True, check=False)


def err(fn, pattern):
    try:
        fn()
    except ValueError as exc:
        require(pattern in str(exc), ("unexpected_rejection", str(exc)))
    else:
        raise AssertionError(pattern)


def synthetic_fiscal_root(out, policy):
    scopes = ["201104", "201105"]
    observed = []
    old = SimpleNamespace(CAPS=dict(disk_reserve_bytes=0, output_bytes=2**20))
    frozen = dict(independent_ready={month: {"test":month} for month in scopes},
                  calculation_plan={"month_keys":384})
    def clone(fn, **bindings):
        observed.append((fn.__name__, bindings))
        if fn.__name__ == "real":
            def run(args, old, runtime, plans, inputs):
                policy_pin, selected, plan_pin = bindings["authorize"]()
                require(policy_pin == plan_pin == policy and selected["prepared_passes"] == 1
                        and selected["independent_ready"] == frozen["independent_ready"], "synthetic_binding")
                args.out.mkdir()
                write_json(args.out / "result.json", dict(keys=384, prepared_objects=709,
                           prepared_bytes=350760923, artificial_harness=True))
            return run
        return fn
    def collect_prior():
        pass
    def real():
        pass
    def inspect(*args):
        return {p: {"commits":[{"test_bucket":b} for b in range(64)],
                    "pending":[], "uncommitted":[]} for p in scopes}
    batch = SimpleNamespace(real=real, collect_prior=collect_prior, inspect_run=inspect)
    runtime = SimpleNamespace(provider=SimpleNamespace(d92=SimpleNamespace(clone=clone)))
    with patch.object(entry, "fiscal_context", return_value=(batch,old,runtime,scopes,None,frozen)):
        entry.fiscal_run(policy, {}, "fiscal162.201104.201105", out)
        err(lambda:entry.fiscal_run(policy, {}, "fiscal162.201104.201105", out), "existing_fiscal_output")
    actual = doc(out / "RESULT_READY.json")[1]
    require(actual["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and
            set(actual["commits"]) == set(scopes) and len(observed) == 2, "synthetic_scoped_fiscal_publish")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("preview", type=Path)
    args = parser.parse_args()
    p = args.preview
    ad, selected = doc(p / "adoption_candidate.json")
    _, inv = doc(p / "dry_run_inventory.json")
    _, cfg = doc(p / "scheduler_tasks.json")
    results = []
    def passed(name, scope=None):
        results.append(dict(name=name, scope=scope))
    require(len({r["source_id"] for r in inv["sources"]}) == 527 and
            len({r["id"] for r in inv["work"]}) == 1928 and
            not {r["source_id"] for r in inv["sources"]}.intersection(inv["skip6"]),
            "inventory_unique_source_and_work")
    require(sum(inv["component_counts"].values()) == 578 and
            inv["component_output_keys"]["PRICE265"] - inv["source_endpoint_pairs"]["PRICE265"] == 51*10263795,
            "technical_component_denominator")
    t = [r for r in cfg["tasks"] if r["command"]]
    require(len(t) == 88 and all(r["family"] == "FISCAL162" and r["resume_policy"] == "fresh_only" for r in t),
            "compute_slots_are_explicit")
    passed("precise_source_component_and_execution_axes")

    call = [HERE/"entry.py"]
    verification = ["fiscal162.201104.201105", "month61.10.2010"]
    for scope in verification:
        result = cli(*call, "preflight", scope, ad["path"], ad["sha256"])
        require(result.returncode == 0, result.stderr)
        value = json.loads(result.stdout)
        require(value["numeric_body_opens"] == 0, "preflight_body_zero")
        write_json(p / f"preflight_{scope}.json", value)
        passed("native_control_preflight", scope)
    observed = cli(*call,"reuse-preflight","fiscal162.reuse.201103",ad["path"],ad["sha256"])
    require(observed.returncode == 0 and json.loads(observed.stdout)["buckets"] == 64, observed.stderr)
    write_json(p / "fiscal_reuse_stat_proof.json", json.loads(observed.stdout))
    passed("historical_acceptance_structure_and_version_proof", "201103")

    for name, mode, scope, digest, error in (
        ("blocked_production", "compute", verification[0], ad["sha256"], "development_config_no_production"),
        ("bad_digest", "preflight", verification[0], "0"*64, "pin_changed"),
        ("unregistered_pair", "preflight", "fiscal162.201104.201107", ad["sha256"], "fiscal_unregistered_scope"),
        ("missing_month_ready", "preflight", "month61.49.2010", ad["sha256"], "monthly_input_and_oracle_unavailable"),
        ("unknown_command_scope", "preflight", "other39.calculate.201001", ad["sha256"], "unregistered_task_shape"),
    ):
        r = cli(*call, mode, scope, ad["path"], digest)
        require(r.returncode != 0 and error in r.stderr and not (RUNS/scope).exists(),
                ("failure_missing", name, r.stderr))
        passed(name)

    with TemporaryDirectory(dir=HERE) as tmp:
        effective = Path(tmp) / "efficacy.json"
        altered = dict(selected, efficacy_authorized=True)
        write_json(effective, altered)
        ref = doc(effective)[0]
        err(lambda:entry.config(effective, ref["sha256"]), "calculation_policy_schema")
        passed("efficacy_disabled_at_adapter_boundary")
        version = copy.deepcopy(selected["fiscal_reuse"]["fiscal162.reuse.201103"])
        version["payload_stat"]["0"][0]["mtime_ns"] += 1
        err(lambda:entry.structural_reuse(version), "reuse_payload_drift")
        passed("stale_payload_stat_rejected_without_rehash")
        synthetic_fiscal_root(Path(tmp) / "synthetic", ad)
        passed("synthetic_fiscal_binding_publication_and_no_overwrite")

    other = cli(HERE / "other39.py")
    require(other.returncode == 0, other.stderr)
    report = json.loads(other.stdout)
    require(report["sources"] == 39 and report["daily"]["keys"] == 328441440 and
            report["monthly"]["keys"] == 3427739 and report["numeric_body_opens"] == 0, "other39_exact_axis")
    write_json(p / "other39_preflight.json", report)
    passed("other39_native_components_full_axis_and_existing_readset")
    write_json(p / "behavior_results.json", dict(status="passed", pid=os.getpid(), tests=results,
               synthetic_factor_values=0, real_new_production_calls=0, effects=False))
    print(json.dumps(dict(status="passed", checks=len(results), new_production_calls=0, pid=os.getpid())))


if __name__ == "__main__":
    main()
