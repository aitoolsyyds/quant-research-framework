"""Generate the full dry-run inventory and composable scheduler task/policy files."""
from __future__ import annotations

from argparse import ArgumentParser
import json
from pathlib import Path
import re
import subprocess

from inventory import (ADOPTION, CTL, FISCAL, HERE, LIMITS, MONTH_RUNNER, MONTH_WAVE,
                       NUM, PIPELINE, PYTHON, RUNS, STAGE, doc, make_inventory,
                       metadata, payload_pin, read_ref, require, sha, write_json)

VALIDATION = PIPELINE / "validation"
B_REQUEST = VALIDATION / "month61_10_2010.json"
B_VALIDATOR = VALIDATION / "validate.py"
MONTH_CHECK = VALIDATION / "month61_generic/check.py"
MONTH_REGISTER = MONTH_CHECK.with_name("registration.py")
MONTH_VALIDATION_MANIFEST = MONTH_CHECK.with_name("delivery_manifest.json")


def pins(*values):
    return [{"path": ref["path"], "sha256": ref["sha256"]} for ref in
            {ref["path"]: ref for ref in values}.values()]


def archive_snapshot():
    d128 = NUM / "D_财报201102与201103实际计算_v128"
    ready, release = doc(d128 / "RESULT_READY.json")
    index = read_ref(release["index"])
    run = Path(index["run"])
    terminal = doc(d128 / "terminal_receipt.json")[0]
    result = {}
    for period in ("201102", "201103"):
        root = CTL / f"D117财报{period}完整月池中控限定验收_v1.json"
        if not root.is_file():
            root = CTL / f"D117财报{period}完整池独立算术与时序中控结果_v1.json"
        acceptance, evidence = doc(root)
        commit = doc(run / f"commit_{period}.json")[0]
        require(evidence["difference_count"] == 0 and evidence["effects"] is False
                and evidence["keys"] == sum(r["keys"] for r in index["buckets"][period]),
                "archived_fiscal_independent_comparison")
        row = dict(period=period, pair=["201102", "201103"], run=str(run), ready=ready,
                   terminal=terminal, acceptance=acceptance, keys=evidence["keys"],
                   artifact=commit, payload_stat={})
        for r in index["buckets"][period]:
            path = Path(r["commit"]["path"])
            values = read_ref(r["commit"])["files"].values()
            row["payload_stat"][str(r["bucket"])] = sorted(
                (payload_pin(ref, path.parent) for ref in values), key=lambda pin:pin["path"])
        result[f"fiscal162.reuse.{period}"] = row
    return result


def archived_month_control():
    # Independently accepted bucket 10 is only a preflight reference, never a
    # new production target. A fresh bucket requires matching annual axes,
    # accepted input evidence and a separately registered independent checker.
    _, request = doc(B_REQUEST)
    old = read_ref(request["index"])
    bucket = "10"
    return {bucket: dict(years=[], preflight_years=[2010],
                         expected_ready=old["bucket_independent_expected_ready"][bucket],
                         input_acceptance=old["bucket_independent_input_acceptance"][bucket],
                         oracle_scope=old["bucket_independent_oracle_release"][bucket])}


def configure_adoption(existing):
    mvc_ref, validation = doc(MONTH_VALIDATION_MANIFEST)
    require(validation["stage"] == STAGE and validation["efficacy_authorized"] is False
            and validation["native_fresh_production_run"] is False, "month_checker_scope")
    checks = {ref["path"]: ref for ref in validation["files"]}
    return dict(schema_version=1, stage=STAGE, efficacy_authorized=False, execution_enabled=False,
                adapter_controls={
                    "fiscal": metadata(FISCAL / "factory.py")[0],
                    "month_wave": metadata(MONTH_WAVE / "wave_run.py")[0],
                    "month_runner": metadata(MONTH_RUNNER / "thinrunner.py")[0],
                    "month_checker_manifest": mvc_ref,
                    "month_independent_checker": metadata(MONTH_CHECK, checks[str(MONTH_CHECK)])[0],
                    "month_checker_registration": metadata(MONTH_REGISTER, checks[str(MONTH_REGISTER)])[0],
                    "fiscal_comparator": metadata(CTL / "verify_D115_month_v1.py")[0],
                    "fiscal_reader_manifest": doc(NUM / "C_财报列式共享依赖独立读取验收准备_v107/"
                                                      "D107_schema_adapter_v1/delivery_manifest.json")[0],
                    "fiscal_codec": doc(NUM / "D_财报共享依赖列式存储校准_v107/schema.json")[0],
                    "fiscal_wire": doc(NUM / "B_财报162输出单位边界_v43/unit_mapping.json")[0],
                }, month_inputs=archived_month_control(),
                fiscal_pairs=[row["periods"] for row in existing["work"] if row["family"] == "FISCAL162"
                              and row["status"] == "registered_candidate"],
                fiscal_reuse=archive_snapshot())


def month_registration(policy_pin, policy, scope, *, preflight=False):
    source = policy["adapter_controls"]["month_checker_registration"]
    metadata(MONTH_REGISTER, source)
    code = metadata(HERE / "entry.py")[0]
    inventory = metadata(HERE / "inventory.py")[0]
    cmd = [str(PYTHON), "-B", "-u", str(MONTH_REGISTER)]
    if preflight:
        cmd.append("--preflight")
    cmd.extend([scope, policy_pin["path"], policy_pin["sha256"], code["sha256"], inventory["sha256"]])
    result = subprocess.run(cmd, cwd=HERE, capture_output=True, text=True, check=True, timeout=30)
    return json.loads(result.stdout)


def scheduler_files(inv, adoption_ref, adoption):
    common = {"schema_version": 1, "stage": STAGE, "efficacy_authorized": False}
    policy_path = adoption_ref["path"]
    digest = adoption_ref["sha256"]
    entry = HERE / "entry.py"
    compare = HERE / "check_fiscal.py"
    inventory_code = metadata(HERE / "inventory.py")[0]
    code_pins = adoption["adapter_controls"]
    tasks = []
    limits = LIMITS["classes"]
    cwd = str(HERE)
    def argv(script, *tail):
        return [str(PYTHON), "-B", "-u", str(script), *tail]

    def register(role, script, tail, resource, cwd, code):
        pid = {"path":str(PYTHON), "sha256":sha(PYTHON.read_bytes())}
        return dict(role=role, argv_prefix=argv(script), tail_regex=tail, checkpoint_safe=False, cwd=cwd,
                    pins=pins(pid, metadata(script)[0], inventory_code, *code),
                    output_schema="declared_outputs_v1" if role == "compute" else "validator_receipt_v1",
                    limits={k:v for k,v in limits[resource].items() if k != "lane"} | {"timeout_seconds":7200})

    for row in inv["work"]:
        scope = row["id"]
        is_fresh = row["status"] == "registered_candidate"
        archived = adoption["fiscal_reuse"].get(scope)
        if not is_fresh and not archived:
            continue
        base = pins(adoption_ref, inv["controls"]["scope"], inv["controls"]["fiscal_schedule"])
        tasks.append(dict(id=scope, family="FISCAL162", dependencies=[], cwd=cwd,
                 command=argv(entry,"compute",scope,policy_path,digest,str(RUNS/scope)) if is_fresh else [],
                 check_command=argv(compare,scope,policy_path,digest),
                 inputs=base if is_fresh else base + pins(archived["acceptance"],
                                                          archived["ready"], archived["terminal"]),
                 outputs=[str(RUNS/scope)] if is_fresh else [archived["artifact"]["path"]],
                 resume_policy="fresh_only" if is_fresh else "reuse_only", resource_class="fiscal" if is_fresh else "comparison",
                 timeout_seconds=7200, max_attempts=1))
        row["registered_task"] = scope
        row["requires_reviewed_adoption"] = is_fresh

    review, b = doc(B_REQUEST)
    require(b["stage"] == STAGE and b["efficacy_authorized"] is False and b["slot"] == [10,2010],
            "month61_archive_validator_scope")
    b_output = VALIDATION / "runs/pipeline_readback_10_2010_v1"
    tasks.append(dict(id=b["task_id"], family="MONTH61", dependencies=[], command=[],
                check_command=argv(B_VALIDATOR, str(B_REQUEST), review["sha256"], str(b_output)),
                cwd=cwd, inputs=pins(review, b["ticket"], b["previous_acceptance"], b["previous_comparison"]),
                outputs=[str(b_output)], resume_policy="reuse_only", resource_class="comparison",
                timeout_seconds=7200, max_attempts=1))
    row = next(r for r in inv["work"] if r["id"] == "month61.10.2010")
    require(row["keys"] == b["structure_keys"], "month61_archive_exact_coverage")
    row.update(status="adopted_readback_candidate", registered_task=b["task_id"], evidence=b["previous_acceptance"])

    exact_scopes = r"fiscal162\.20[0-9]{4}\.20[0-9]{4}"
    reuse_scopes = r"fiscal162\.reuse\.20110[23]"
    endings = [re.escape(policy_path), digest]
    entries = [
        register("compute", entry, ["compute", exact_scopes, *endings, re.escape(str(RUNS))+"/"+exact_scopes], "fiscal", cwd,
                 [code_pins["fiscal"], adoption_ref]),
        register("check", compare, [f"(?:{exact_scopes}|{reuse_scopes})", *endings], "comparison", cwd,
                 [metadata(entry)[0], adoption_ref, *[p for n,p in code_pins.items() if n.startswith("fiscal")]]),
        register("check", B_VALIDATOR, [re.escape(str(B_REQUEST)), review["sha256"], re.escape(str(b_output))],
                 "comparison", cwd, [review]),
    ]
    registration = month_registration(adoption_ref, adoption, "month61.10.2010", preflight=True)
    classes = dict(limits)
    classes[registration["check_resource_class"]] = registration["resource_class_spec"]
    entries.append(registration["registry"])
    approved_months = [(int(b), y) for b, proof in adoption["month_inputs"].items() for y in proof["years"]]
    if approved_months:
        month_scope = r"month61\.[0-6][0-9]\.20[0-9]{2}"
        axis = {(r["bucket"], r["year"]):r for r in inv["work"] if r["family"] == "MONTH61"}
        require(len(approved_months) == len(set(approved_months)), "duplicate_month_axis")
        require(all(b in set(range(14,64)) - {35,44} and (b,y) in axis for b,y in approved_months),
                "old_or_unregistered_month_bucket")
        for bucket, year in sorted(approved_months):
            row = axis[bucket,year]
            scope = row["id"]
            provider = month_registration(adoption_ref, adoption, scope)
            out = str(RUNS/scope)
            require(provider["output"] == out and provider["formal_keys"] == row["keys"] and
                    provider["formal_key_sha256"] == row["key_sha256"] and
                    provider["registry"] == registration["registry"], "monthly_dispatch_binding")
            tasks.append(dict(id=scope, family="MONTH61", dependencies=[], cwd=cwd,
                command=argv(entry,"compute",scope,policy_path,digest,out),
                check_command=provider["check_command"], check_resource_class=provider["check_resource_class"],
                inputs=pins(*provider["inputs"], inv["controls"]["month_axis"]),
                outputs=[out], resume_policy="fresh_only", resource_class="month", timeout_seconds=7200,
                max_attempts=1))
            row.update(status="registered_candidate",registered_task=scope,requires_reviewed_adoption=True)
        out_regex = re.escape(str(RUNS))+"/"+month_scope
        entries.append(register("compute", entry, ["compute",month_scope,*endings,out_regex], "month",cwd,
                                [adoption_ref,code_pins["month_runner"],code_pins["month_wave"]]))
    inv["month_independent_check"] = registration

    return (common | dict(resource_limits=dict(LIMITS,classes=classes), tasks=tasks),
            common | dict(state_dir=str(HERE/"scheduler_preview_state"), output_roots=[str(RUNS)],
                          reuse_roots=[str(VALIDATION/"runs"), *sorted({r["run"]
                          for r in adoption["fiscal_reuse"].values()})], entries=entries))


def merge_technical(config, policy):
    """Compose the technical owner's existing dry-run fragment without rewriting commands."""
    source = PIPELINE / "technical_adapter"
    cre, other = doc(source / "dry_config.json")
    pre, routes = doc(source / "dry_policy.json")
    for item in (other, routes):
        require(item["schema_version"] == 1 and item["stage"] == STAGE and
                item["efficacy_authorized"] is False, "technical_scope")
    classes = dict(config["resource_limits"]["classes"])
    extra = other["resource_limits"]
    require(not classes.keys() & extra["classes"].keys()
            and all(t["family"] in {"PRICE265", "PRICE265-QUAL", "PRICE188"}
                    and t["resume_policy"] == "reuse_only" for t in other["tasks"]),
            "nonoverlapping_technical_ownership")
    classes.update(extra["classes"])
    combined = dict(config)
    combined["resource_limits"] = dict(config["resource_limits"], classes=classes)
    combined["tasks"] = config["tasks"] + other["tasks"]
    routes_combined = dict(policy, entries=policy["entries"] + routes["entries"],
                          output_roots=sorted(set(policy["output_roots"] + routes["output_roots"])),
                          reuse_roots=sorted(set(policy["reuse_roots"] + routes.get("reuse_roots", []))))
    return combined, routes_combined, [cre, pre]


def main():
    p = ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--include-technical", action="store_true")
    p.add_argument("--adoption", type=Path)
    args = p.parse_args()
    out = args.out
    require(out.is_absolute() and out.resolve() == out and out.parent == HERE, "owned_configuration_output")
    out.mkdir()
    inv = make_inventory()
    candidate = configure_adoption(inv)
    if args.adoption is None:
        policy = out / ADOPTION.name
        write_json(policy, candidate)
    else:
        from entry import config
        policy = args.adoption
        require(policy.parent == HERE and policy.suffix == ".json", "owned_one_time_policy")
        ref, actual = doc(policy)
        config(policy, ref["sha256"], execution=True)
        # Extra MONTH61 evidence may be admitted by the operator, while the
        # already frozen validators, calculation set and historical proofs stay pinned.
        for key in ("schema_version","stage","efficacy_authorized","fiscal_pairs","fiscal_reuse"):
            require(actual[key] == candidate[key], ("adoption_scope_changed", key))
        require(all(actual["adapter_controls"].get(k) == v for k,v in candidate["adapter_controls"].items()),
                "adoption_code_drift")
        candidate = actual
    cfg, registry = scheduler_files(inv, doc(policy)[0], candidate)
    if args.include_technical:
        cfg, registry, inv["technical_fragment_pins"] = merge_technical(cfg, registry)
    for name, body in (("dry_run_inventory.json", inv), ("scheduler_tasks.json", cfg),
                       ("scheduler_policy_candidate.json", registry)):
        write_json(out / name, body)
    print(json.dumps({"sources":len(inv["sources"]), "work_units":len(inv["work"]),
                      "scheduler_tasks":len(cfg["tasks"]), "activation":candidate["execution_enabled"],
                      "component_output_keys":inv["component_output_keys"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
