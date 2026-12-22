"""MONTH61 checkpoint wrapper over frozen A92 production and B108 independent comparison."""
import argparse
import os
from pathlib import Path
import re
import shutil
import sqlite3

from controls import B101, CTL, HERE, MIB, PIPE, STATE, WAVE
from controls import bound, doc, module, need, publish


SLOT = re.compile(r"month61\.([0-5][0-9]|6[0-3])\.(201[0-9]|202[0-5])")
STAGE = "calculation_correctness_only"
ADOPTION = "ADOPTED_MONTH61_AUTONOMOUS_SCHEDULER_V1"


def scope_slot(scope):
    match = SLOT.fullmatch(scope)
    need(match is not None, "MONTH61_SCOPE")
    return tuple(map(int, match.groups()))


def current_attempt(scope, role, state=STATE):
    receipt = Path(os.environ["PIPELINE_RECEIPT"])
    task = os.environ["PIPELINE_TASK_ID"]
    identity = os.environ["PIPELINE_TASK_IDENTITY"]
    attempt = int(os.environ["PIPELINE_ATTEMPT"])
    mode = os.environ["PIPELINE_RUN_MODE"]
    need(task == scope and re.fullmatch(r"[0-9a-f]{64}", identity) and attempt >= 1 and
         mode in {"fresh", "checkpoint", "reuse"} and receipt.resolve() == receipt and
         receipt == state/"attempts"/task/f"{role}-{attempt:03}"/"receipt.json" and
         not receipt.exists(), "OWNED_MONTH61_ATTEMPT")
    database = state/"pipeline.sqlite3"
    need(database.is_file() and database.resolve() == database, "OWNED_MONTH61_DATABASE")
    with sqlite3.connect(database.as_uri()+"?mode=ro", uri=True) as db:
        row = db.execute(
            "SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts FROM tasks WHERE id=?",
            (task,)).fetchone()
    active_state = "checking" if role == "check" else "running"
    need(row is not None and row[:4] == (identity, active_state, role, mode) and
         row[6 if role == "check" else 5] == attempt and
         (role != "check" or mode == "reuse" or row[4] == 1), "MONTH61_ACTIVE_SCHEDULER_CLAIM")
    return dict(task=task, identity=identity, mode=mode, index=attempt, directory=receipt.parent,
                receipt=receipt, settled_compute=row[5])


def approval(path, digest, scope, lane):
    need(path.parent == CTL and path.name.startswith("MONTH61自动流水线") and
         path.name.endswith(".json"), "ONLY_SCOPE_ADOPTION")
    policy, pin = doc(path, digest)
    need(policy["status"] == ADOPTION and policy["stage"] == STAGE and policy["effects"] is False
         and policy["state_dir"] == str(STATE), "MONTH61_ADOPTION_SCOPE")
    inventory = bound(policy["inventory"])
    need(inventory["status"] == "METADATA_ONLY_NO_PRODUCTION"
         and len(inventory["rows"]) == 1024 and len(inventory["formal_source_ids"]) == 61,
         "MONTH61_INVENTORY_PRECONDITION")
    b,y = scope_slot(scope)
    row, = (row for row in inventory["rows"] if (row["bucket"],row["year"]) == (b,y))
    need(scope in policy[lane], "ANNUAL_TASK_NOT_ADOPTED")
    if lane == "archives":
        need(row["route"] == "UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE"
             and policy[lane][scope] == row["unbooked_producer"], "ARCHIVE_ONLY_ROUTE")
    else:
        need(row["route"] == "WAIT_B101_EXPECTATION_AND_ADOPTION" and row["overlay_keys"] == 0,
             "BASE_ONLY_EXACT_NEW_SCOPE")
    return pin, policy, inventory, row


def binding(scope, adoption, policy, inventory, item):
    bucket, year = scope_slot(scope)
    chooser = policy["annual"][scope]
    need(set(chooser) == {"expected_ready", "input_acceptance", "oracle_scope"},
         "EXACT_INDEPENDENT_PROOF_FIELDS")
    source = bound(item["source_readset"])
    index = bound(inventory["a97_schedule"])
    bsource, = (c for c in index["buckets"] if c["bucket"] == bucket)
    official, = (r for r in bsource["year_jobs"] if r["year"] == year)
    need(bsource["readset"] == item["source_readset"] and
         (item["keys"],item["full_key_sha256"]) ==
         (official["expected_keys"],official["expected_key_sha256"]) and
         official["base_encoded_plus_decoded_upper_bytes"] <= 256*MIB and official["overlay_keys"] == 0,
         "MONTH61_AXIS_OR_INPUT_BUDGET")
    ready_path = Path(chooser["expected_ready"]["path"])
    home = ready_path.parent
    need(home.name == f"bucket_{bucket:02}" and home.parent.parent == B101 and
         ready_path == home/"EXPECTED_READY.json" and
         Path(chooser["input_acceptance"]["path"]) == home/"verified_input_v1/input_receipt.json" and
         Path(chooser["oracle_scope"]["path"]).parent == CTL, "MONTH61_INDEPENDENT_READY_PATH")
    wave = module("_month61_wave",WAVE/"wave_run.py",policy["code"]["wave"])
    _, adapter, _ = wave.components()
    axis, runner = adapter.common()
    need(runner.LAUNCHER_SHA == policy["code"]["launcher"]["sha256"], "MONTH61_LAUNCHER_BUILD")
    plan = axis.formal_plan(bucket,year,axis.authority())
    exact = plan["exact_scope"]
    need((exact["bucket"],exact["year"],exact["keys"],exact["canonical_keys_sha256"]) ==
         (bucket,year,item["keys"],item["full_key_sha256"]) and
         set(exact["source_ids"]) == set(inventory["formal_source_ids"]), "MONTH61_EXACT_FULL_AXIS")
    runner.staged_phase_axis(plan)
    check = module("_month61_checker",PIPE/"validation/month61_generic/check.py",policy["code"]["check"])
    c = check.Controls()
    kernel = check.load_source("_month61_b108",check.B108,check.B108_SHA)
    prepared = source["base_input_manifest"]
    chooser = chooser | {"years":[year]}
    context,clocks = check.expected_context(c,kernel,plan,official,prepared,chooser)
    # The independent receipt may reserve other years for overlay. Only the current
    # ordinary year is authorized by expected_context and the exact full C79 axis.
    release = c.expected(chooser["oracle_scope"])
    need(release["effects"] is release["original_source_opens"] is release["production_result_opens"] is False
         and (context["summary"]["sample_keys"],context["summary"]["sample_sha"]) ==
         (item["source_expectation_keys"],item["source_expectation_keys_sha256"]),
         "MONTH61_RELEASE_AND_PRESPECIFIED_SAMPLE")
    for name in ("verified_input_v1/sample_prefix.parquet","expected_v1/expected_rows.jsonl.gz",
                 "expected_v1/dependency_nodes.jsonl.gz"):
        ref = context["refs"][name]
        body = Path(ref["path"])
        need(body == home/name and body.is_file() and body.stat().st_size == ref["bytes"],
             "MONTH61_INDEPENDENT_BODY_PIN_OR_SIZE")
    return runner,plan,prepared,chooser,(check,c,kernel,context,clocks)

def owned_control(path, value):
    if not path.exists():
        return publish(path,value)
    got,pin = doc(path)
    need(got == value, "IMMUTABLE_MONTH61_OUTPUT_IDENTITY:"+path.name)
    return pin


def attempt_stamp(checkpoint, out, env, identity):
    controls = out/"scope.json"
    need(not out.exists() or (env["mode"] == "checkpoint" and controls.is_file()),
         "UNOWNED_OR_FRESH_MONTH61_OUTPUT")
    scope_pin, attempt_dir, pin = checkpoint.init(out,identity,env)
    for prior in sorted((out/"producer_attempts").glob("*/started.json")):
        if prior != attempt_dir/"started.json":
            stamp, _ = doc(prior)
            need(stamp["scope"] == scope_pin and stamp["task_id"] == env["task"] and
                 stamp["task_identity"] == env["identity"] and stamp["index"] < env["index"] and
                 prior.parent.name == f'{stamp["index"]:03}', "PREVIOUS_ATTEMPT_SCOPE_OR_SEQUENCE")
            checkpoint.prior_native(env,stamp)
    return attempt_dir,pin


def produce(scope, out, env, adoption, policy, loaded):
    runner, plan, prepared, chooser, _ = loaded
    out.parent.mkdir(exist_ok=True)
    need(shutil.disk_usage(out.parent).free >= runner.CAP["disk"]+runner.OWNED_OUTPUT_CAP,
         "MONTH61_INITIAL_DISK_RESERVE")
    checkpoint = module("_month61_checkpoint",PIPE/"runtime_multifamily_v1/checkpoint_v1/checkpoint.py",
                        policy["code"]["checkpoint"])
    identity = dict(task_id=scope,task_identity=env["identity"],adoption=adoption,
                    axis=plan["exact_scope"]["canonical_keys_sha256"],expectation=chooser["expected_ready"],
                    prepared=prepared,version=1,effects=False)
    attempt, stamp = attempt_stamp(checkpoint,out,env,identity)
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)

    def persist(path, raw):
        need(path.is_relative_to(out) and len(raw)+4096 <= runner.local_room(out), "MONTH61_OWNED_OUTPUT_BUDGET")
        runner.publish(path,raw)

    runner.persist = persist
    with runner.exclusive(out):
        plan_ref = owned_control(out/"plan.json",plan)
        binding_ref = owned_control(out/"compute_binding.json", dict(adoption=adoption,plan=plan_ref,
                     expected_ready=chooser["expected_ready"],prepared_manifest=prepared,effects=False))
        rx = runner.Inputs()
        rx.register({runner.A73/"prepare_bucket.py":runner.PREPARE_SHA})
        paths = set()
        trace, totals = runner.observe_io(rx,out,True,paths)
        progress = {"stage":"bind_month61_context"}
        with runner.ExitStack() as stack, runner.record_run_failure(out,"baseline",True,trace,progress,rx,totals):
            _, c, p, _, _, schema = runner.frozen_context(rx)
            exact = plan["exact_scope"]
            engine = runner.calculation_engine(rx,"REAL")
            need(set(engine.catalog) == set(exact["source_ids"]), "MONTH61_CALCULATION_CATALOG")
            release = dict(prepared_manifest=prepared,batch_plan=plan_ref,
                           independent_input_acceptance_sha256=chooser["input_acceptance"]["sha256"],
                           independent_expectations_sha256=chooser["expected_ready"]["sha256"])
            cache,sessions,refs,geo,ns,parent = runner.real_packet(rx,release,exact,c,p,schema,engine,paths)
            stack.callback(runner.close_cache,cache)
            progress["cache"] = cache
            note = runner.run_phase(out,"baseline",rx,engine,plan,cache,sessions,refs,geo,ns,parent,progress)
            commits = committed_set(out,plan,note["identity"])
            need(sum(note["counts"].get(k,0) for k in ("new_keys","skipped_existing_keys")) == exact["keys"],
                 "MONTH61_REUSED_AND_NEW_KEYS")
            runner.save(attempt/"RESULT_READY.json",dict(schema_version=1,status="PRODUCED_AWAITING_INDEPENDENT_CHECK",
                        effects=False,scope=scope,stage=STAGE,task_identity=env["identity"],
                        plan=plan_ref,compute_binding=binding_ref,attempt=stamp,commits=commits,
                        key_count=exact["keys"],input_io=note,audited_control_bytes=totals["control"]))


def committed_set(out,plan,identity):
    expected = {f'{phase}_{node["sequence"]:02d}':node for phase,group in plan["phase_keys"].items()
                for node in group["microbatches"]}
    base = out/"baseline"
    need({p.name for p in base.iterdir()} == set(expected), "MONTH61_INCOMPLETE_COMMITS")
    pins = []
    for tag,node in sorted(expected.items()):
        record,ref = doc(base/tag/"commit.json")
        need(record["identity"] == identity and record["part"] == tag and
             record["keys"] == node["keys"] and record["key_sha256"] == node["expected_canonical_key_sha256"],
             "MONTH61_COMMIT_SCOPE")
        pins.append(ref)
    return pins


def deduplicated(pins):
    found = {}
    for pin in pins:
        need(pin["path"] not in found or found[pin["path"]] == pin, "CONFLICTED_MONTH61_EVIDENCE_PIN")
        found[pin["path"]] = pin
    return list(found.values())


def actual_completion(out, env, adoption, scope, plan, prepared, chooser, checkpoint, *, origin="REAL"):
    folder = out/"producer_attempts"/f'{env["settled_compute"]:03}'
    ready, ready_pin = doc(folder/"RESULT_READY.json")
    stamp, stamp_pin = doc(folder/"started.json",ready["attempt"])
    identity, identity_pin = doc(out/"scope.json",stamp["scope"])
    need(identity == dict(task_id=scope,task_identity=env["identity"],adoption=adoption,
                         axis=plan["exact_scope"]["canonical_keys_sha256"],expectation=chooser["expected_ready"],
                         prepared=prepared,version=1,effects=False) and
         stamp["task_id"] == scope and stamp["task_identity"] == env["identity"] and
         stamp["index"] == env["settled_compute"] and stamp["mode"] == env["mode"],
         "MONTH61_ATTEMPT_TO_SCOPE")
    native = checkpoint.prior_native(env,stamp,for_check=True)
    plan_check = bound(ready["plan"])
    need(Path(ready["plan"]["path"]) == out/"plan.json" and plan_check == plan and
         Path(ready["compute_binding"]["path"]) == out/"compute_binding.json" and
         bound(ready["compute_binding"]) == dict(adoption=adoption,plan=ready["plan"],
           expected_ready=chooser["expected_ready"],prepared_manifest=prepared,effects=False),
         "MONTH61_CHECK_EXACT_INPUT_BINDING")
    note,note_pin = doc(out/f'invocation_baseline_{stamp["pid"]}.json')
    counts = note["counts"]
    need(ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and ready["schema_version"] == 1 and
         ready["scope"] == scope and ready["effects"] is False and ready["stage"] == STAGE and
         ready["task_identity"] == env["identity"] and note == ready["input_io"] and
         note["phase"] == "baseline" and note["origin"] == origin and note["pid"] == stamp["pid"] and
         (note["bucket"],note["year"]) == scope_slot(scope) and
         note["scope_key_sha256"] == plan["exact_scope"]["canonical_keys_sha256"] and
         note["original_quote_opens"] == note["emitted_intermediate_gzip"] == 0 and
         sum(counts.get(k,0) for k in ("new_keys","skipped_existing_keys")) ==
         ready["key_count"] == plan["exact_scope"]["keys"], "MONTH61_SUCCESSFUL_NATIVE_CLOSURE")
    return ready,note,[ready_pin,stamp_pin,identity_pin,ready["plan"],ready["compute_binding"],note_pin,*native]


def independent(scope, out, env, adoption, policy, loaded):
    runner,plan,prepared,chooser,independent_input = loaded
    check,c,kernel,context,clocks = independent_input
    checkpoint = module("_month61_checkpoint",PIPE/"runtime_multifamily_v1/checkpoint_v1/checkpoint.py",
                        policy["code"]["checkpoint"])
    ready,note,native = actual_completion(out,env,adoption,scope,plan,prepared,chooser,checkpoint)
    versions = dict(commit_schema_version=runner.COMMIT_VERSION,commit_verifier_sha256=runner.VERIFIER_SHA,
                    checkpoint_launcher_sha256=runner.LAUNCHER_SHA,checkpoint_runtime_config_sha256=runner.RUNTIME_SHA)
    need(all(note["checkpoint_validation_versions"][k] == v for k,v in versions.items())
         and note["runtime_config_sha256"] == runner.RUNTIME_SHA, "MONTH61_CHECK_COMMIT_BUILD")
    product,bound_product = check.inspect_product(c,out,plan,ready["commits"],note["identity"],versions)
    product["pid"] = note["pid"]
    versions["axis_sha256"] = runner.AXIS_CODE_SHA
    pins = deduplicated([*native,adoption,prepared,chooser["expected_ready"],chooser["oracle_scope"]])
    row,result,readset = check.compare_native(c,context,clocks,product,bound_product,native[0],versions,pins,
                                               env["directory"],kernel)
    receipt = check.make_receipt(scope,env["identity"],context["summary"],
        dict(readset_sha256=readset["sha256"],expected_ready_sha256=chooser["expected_ready"]["sha256"],
             policy_sha256=adoption["sha256"]),versions|{"b108":check.B108_SHA,"checkpoint_wrapper":1},row,
        deduplicated([*pins,*bound_product[2],result,readset]),[native[0],*bound_product[2]])
    publish(env["receipt"],receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase",choices=("compute","check"))
    parser.add_argument("scope")
    parser.add_argument("adoption",type=Path)
    parser.add_argument("sha256")
    parser.add_argument("out",type=Path)
    args = parser.parse_args()
    need(args.out == HERE/"runs"/args.scope and args.out.resolve() == args.out,
         "MONTH61_EXACT_ANNUAL_OUTPUT")
    adopted,policy,inventory,row = approval(args.adoption,args.sha256,args.scope,"annual")
    env = current_attempt(args.scope,args.phase)
    need(env["mode"] in ("fresh","checkpoint"), "MONTH61_CHECKPOINT_MODE")
    loaded = binding(args.scope,adopted,policy,inventory,row)
    (produce if args.phase=="compute" else independent)(args.scope,args.out,env,adopted,policy,loaded)


if __name__ == "__main__":
    main()
