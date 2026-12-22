"""Use the frozen independent D115 comparison body with pipeline-scoped inputs."""
from argparse import ArgumentParser
import ast
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import sqlite3
import sys
from tempfile import NamedTemporaryFile

from entry import config, fiscal_context, module, structural_reuse
from inventory import (CTL, HERE, NUM, RUNS, STAGE, doc, metadata, read_ref, require)

CORE = CTL / "verify_D115_month_v1.py"
READER = NUM / "C_财报列式共享依赖独立读取验收准备_v107/D107_schema_adapter_v1"
SCHEMA = NUM / "D_财报共享依赖列式存储校准_v107/schema.json"
WIRE = NUM / "B_财报162输出单位边界_v43/unit_mapping.json"


def checked(pin):
    path = Path(pin["path"])
    require(path.is_absolute() and path.resolve() == path and
            path.stat().st_size == pin["bytes"] <= 32 * 2**20, "bounded_compare_payload")
    with path.open("rb") as handle:
        body = handle.read(pin["bytes"] + 1)
    require(len(body) == pin["bytes"] and hashlib.sha256(body).hexdigest() == pin["sha256"],
            "comparison_member_changed")
    return body


def comparator(policy):
    bound = policy["adapter_controls"]
    _, source = metadata(CORE, bound["fiscal_comparator"])
    tree = ast.parse(source, filename=str(CORE))
    start = next(i for i, node in enumerate(tree.body) if isinstance(node, ast.FunctionDef) and node.name == "diff")
    end = next(i for i, node in enumerate(tree.body[start:], start)
               if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
               and node.targets[0].id == "out")
    # The independently written comparison loop and tolerances run unmodified.
    # Its historical path setup and CTL publication remain outside this call.
    code = compile(ast.Module(body=tree.body[start:end], type_ignores=[]), str(CORE), "exec")
    reader_ref = read_ref(bound["fiscal_reader_manifest"])["members"]["adapter.py"]
    reader = module("_pipeline_c107_independent", READER / "adapter.py", reader_ref)
    schema = read_ref(bound["fiscal_codec"])
    wire = read_ref(bound["fiscal_wire"])["sources"]
    return code, reader.Partition, schema, wire


def compare_month(kernel, period, out, plan, ready, commits):
    code, partition, schema, wire = kernel
    proof = read_ref(ready)["months"][period]
    def key(row):
        return tuple(row[k] for k in ("source_id", "security_id", "period_id", "signal_available_at"))
    expected = {}
    for line in gzip.decompress(checked(proof["expected_rows"])).splitlines():
        row = json.loads(line)
        k = key(row)
        require(k not in expected, "duplicate_independent_key")
        expected[k] = row
    require(len(expected) == proof["keys"] == 2916 and set(commits) == set(range(64)),
            "complete_independent_sample_and_commit_axes")
    require(all(doc(out / f"bucket={b:02}/commit.json")[0] == ref for b, ref in commits.items()),
            "comparison_requires_committed_files")
    env = dict(globals(), OUT=out, period=period, expected=expected, plan=plan, schema=schema,
               wire=wire, Partition=partition, key=key, sources=set(wire), natives=set(plan["targets"]),
               seen=set(), compared=set(), states=Counter(), differences=Counter(), examples=[],
               exact=0, tolerant=0, version_occurrences=0)
    exec(code, env)
    result = env["result"]
    require(result["difference_count"] == 0 and result["independent_cases"] == 2916
            and result["keys"] == plan["total_keys"] and result["effects"] is False,
            ("independent_comparison_failed", result))
    return result


def publish(path, report):
    require(path.is_absolute() and path.resolve() == path and not path.exists(), "fresh_scheduler_receipt")
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            handle.write((json.dumps(report, ensure_ascii=False, sort_keys=True) + "\n").encode())
            handle.flush()
            os.fsync(handle.fileno())
            os.link(tmp, path)
        finally:
            tmp.unlink()


def native_compute_exit(scope, out):
    attempt = Path(os.environ["PIPELINE_RECEIPT"]).parent
    state_dir = attempt.parents[2]
    require(attempt.parent == state_dir/"attempts"/scope and
            re.fullmatch(r"check-[0-9]{3,}", attempt.name), "fiscal_check_attempt_directory")
    db_path = state_dir/"pipeline.sqlite3"
    require(db_path.is_file() and db_path.resolve() == db_path, "fiscal_scheduler_state")
    with sqlite3.connect(db_path.as_uri()+"?mode=ro", uri=True) as db:
        row = db.execute("SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts "
                         "FROM tasks WHERE id=?", (scope,)).fetchone()
    require(row is not None and row[:5] == (os.environ["PIPELINE_TASK_IDENTITY"],"checking","check","fresh",1)
            and row[5] >= 1 and row[6] == int(attempt.name.split("-")[1]), "fiscal_settled_compute_required")
    terminal_ref, terminal = doc(attempt.parent/f"compute-{row[5]:03d}/exit.json")
    attempt_ref, produced = doc(out/"attempt.json")
    require(type(terminal["native_exit"]) is int and terminal["native_exit"] == 0
            and terminal["phase"] == "compute" and terminal["mode"] == "fresh"
            and terminal["reason"] is None and terminal["pid"] == produced["pid"],
            "fiscal_native_compute_identity")
    return terminal_ref, attempt_ref


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("scope")
    parser.add_argument("policy", type=Path)
    parser.add_argument("sha256")
    args = parser.parse_args()
    require(sys.flags.optimize == 0 and (args.policy.parent == HERE or args.policy.parent.parent == HERE), "checked_config_location")
    pin, policy = config(args.policy, args.sha256)
    identifier = args.scope
    reuse = identifier in policy["fiscal_reuse"]
    terminal_pins = []
    require(reuse or re.fullmatch(r"fiscal162\.20[0-9]{4}\.20[0-9]{4}", identifier),
            "fiscal_comparison_task_shape")
    if reuse:
        review = policy["fiscal_reuse"][identifier]
        structural_reuse(review)
        periods = review["pair"]
        selected = [review["period"]]
        out = Path(review["run"])
        result_ref = review["artifact"]
        index = read_ref(read_ref(review["ready"])["index"])["buckets"]
        commits = {p: {item["bucket"]: item["commit"] for item in index[p]} for p in selected}
        require(read_ref(result_ref)["keys"] == review["keys"], "archived_period_commit")
    else:
        require(policy["execution_enabled"], "development_config_no_production_check")
        periods = selected = identifier.split(".")[1:]
        out = RUNS / identifier
        terminal_pins = list(native_compute_exit(identifier, out))
        result_ref, ready = doc(out / "RESULT_READY.json")
        require(ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and
                ready["policy"] == pin and ready["native_scope"] == identifier and
                ready["effects"] is False and set(ready["commits"]) == set(periods),
                "new_producer_receipt")
        result = read_ref(ready["result"])
        require(result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923
                and result["effects"] is False and set(result["months"]) == set(periods), "new_calc_scope")
        commits = {}
        for p, m in ready["commits"].items():
            require(not m["pending"] and not m["uncommitted"], "incomplete_new_month")
            commits[p] = {int(b): ref for b, ref in m["commits"].items()}
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    _, _, _, _, _, frozen = fiscal_context(policy, periods)
    kernel = comparator(policy)
    checks = [compare_month(kernel, p, out / f"period={p}", frozen["calculation_plan"]["months"][p],
                           frozen["independent_ready"][p], commits[p]) for p in selected]
    counts = dict(keys=sum(r["keys"] for r in checks), samples=sum(r["independent_cases"] for r in checks),
                  exact=sum(r["finite_exact_matches"] for r in checks),
                  tolerance=sum(r["finite_tolerance_matches"] for r in checks))
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    require(rss <= 2 * 2**30, "independent_comparison_rss")
    counts["peak_rss_bytes"] = rss
    if "PIPELINE_RECEIPT" in os.environ:
        identity = os.environ["PIPELINE_TASK_IDENTITY"]
        require(os.environ["PIPELINE_TASK_ID"] == identifier and
                re.fullmatch("[0-9a-f]{64}", identity), "validator_task_binding")
        known = policy["adapter_controls"]
        pins = [pin, result_ref, known["fiscal_comparator"], *terminal_pins, *{r["path"]: r for r in
                [frozen["independent_ready"][p] for p in selected]}.values()]
        if reuse:
            pins.extend([review["acceptance"], review["terminal"], review["ready"]])
        report = dict(schema_version=1, task_id=identifier, task_identity=identity,
             status="passed", complete=True, scope=dict(stage=STAGE, family="FISCAL162",
             periods=selected, efficacy_authorized=False),
             observed=dict(counts={
                 "structure":dict(mode="full", checked=counts["keys"],
                                  expected=sum(frozen["calculation_plan"]["months"][p]["total_keys"]
                                               for p in selected), differences=0),
                 "numeric":dict(mode="prespecified_sample", checked=counts["samples"],
                                expected=2916 * len(selected), differences=0),
             }, metrics=counts, versions={"independent_core":known["fiscal_comparator"]["sha256"]},
                 pins=pins),
             comparison=dict(mode="tolerance", passed=True, abs=1e-12, rel=1e-12),
             limitations=["Independent arithmetic covers prespecified samples",
                          "Historical availability follows the modeled clock and preserves actual publication unknown"],
             artifacts=[{"path": result_ref["path"], "sha256": result_ref["sha256"]}])
        publish(Path(os.environ["PIPELINE_RECEIPT"]), report)
    print(json.dumps(dict(status="independent_check_passed", periods=selected, **counts,
                          output_artifact=result_ref, effects=False), ensure_ascii=False))


if __name__ == "__main__":
    main()
