"""Frozen A-only supplemental check for two retained MONTH61 bucket-years."""
from collections import Counter
import ast
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import sys

HERE = Path(__file__).resolve().parent
WAVE5 = HERE.parent / "wave5"
sys.path.insert(0, str(WAVE5))
from check_batch import HIST, NATIVE, ORDER, PIPE, ROOT, Scope, checked, digest, doc, exit_readback, module, need, pin, save
from isolated_entry import install_write_boundary

PHASES = ("input", "expected", "readback", "compare")
PRECEDENT = HERE.parent / "wave4/month61.49.2012_A"
STUDY = HIST.parent / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
BASE_RESULT_SHA = "6f693e993419ba7b0abab8323636ede96d8ac319fd3f93a629b832e7e7dfda5c"
FROZEN_TOLERANCE = {"abs":1e-12, "rel":1e-10}


def frozen_wave5():
    return doc(checked({"path": str(WAVE5 / "RESULT.json"), "sha256": BASE_RESULT_SHA}))


def key_sha(keys):
    wire = json.dumps(sorted(keys),sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False)
    return hashlib.sha256(wire.encode()).hexdigest()


def samples(a, b):
    a_keys = {(month, n, key, "raw") for month,natives in a["independent_sample"]["by_month"].items()
              for n in natives for key in a["exact_scope"]["source_ids"]}
    b_keys = {tuple(key) for key in b["sample"]}
    return a_keys, b_keys


def create_plan(s, home):
    wave5 = frozen_wave5()
    prior, = (row for row in wave5["verification_rows"] if row["scope"] == s.id)
    scope_evidence = prior["A_sample_scope"]
    a_ref, b_ref = (scope_evidence[k] for k in ("A_plan","B_prespecified"))
    a, b_all = doc(checked(a_ref)), doc(checked(b_ref))
    year = str(s.year)
    b = b_all["years"][year]
    a_keys, b_keys = samples(a,b)
    extra = a_keys - b_keys
    need((len(a_keys),len(b_keys),len(a_keys & b_keys),len(extra)) ==
         tuple(scope_evidence[k] for k in ("A_fixed_keys","B_fixed_keys","A_intersect_B","A_only_unchecked_in_wave5"))
         and len(extra) == 732 and len(b_keys) == 1464 and key_sha(b_keys) == prior["B_sample_key_sha256"],
         "Original A and B fixed selections differ from Wave 5 evidence")
    if "historical_A_gap" in scope_evidence:
        need(extra == set(map(tuple, doc(checked(scope_evidence["historical_A_gap"]))["A_not_B"])),
             "Historical A gap differs from fixed coordinates")
    ready = doc(checked(prior["historical_ready"]))
    source_ids = a["exact_scope"]["source_ids"]
    need(ready["plan"] == a_ref and b_all["sources"] == source_ids
         and a["exact_scope"]["canonical_keys_sha256"] == prior["B_full_key_sha256"],
         "Retained product or factor list scope changed")
    source_ref = b_all["source_readset"]
    source = doc(checked(source_ref))
    base = source["base_readset"]
    idx = doc(checked(source["input_index"]))
    per = {}
    for month, n in sorted({(k[0],k[1]) for k in extra}):
        axis = b["monthly_axis"][month]
        per.setdefault(str(n), []).append({"period_id":month,"observation_endpoint":axis["observation_endpoint"],
                                           "score_at":axis["score_at"]})
    caps = {n:max(t["observation_endpoint"] for t in seats) for n,seats in per.items()}
    need(all(cap <= base["production_native_caps"][n] for n,cap in caps.items()),
         "Selected exact cutoff exceeds the original readset")
    selected_windows = {(n,x["path"],x["cache_row_group"]):x for n,cap in caps.items()
                        for x in idx["observations"][n]["windows"] if x["day_start"] <= cap}
    approved_parts = {p["path"]:p for p in base["parts"]}
    approved_ordinals = {p["path"]:i for i,p in enumerate(base["parts"])}
    approved_frames = {tuple(frame) for frame in base["production_union_frames"]}
    need(all((int(n),approved_ordinals[path],group,window["rows"],window["day_start"],
              window["day_end"],window["hash"]) in approved_frames
             for (n,path,group),window in selected_windows.items()), "Prepared frame outside original A readset")
    exact_parts = [approved_parts[path] for path in sorted({q[1] for q in selected_windows})]
    b_receipt = s.b_home / "verified_input_v1/input_receipt.json"
    b_expected = prior["frozen_B_expectation_ready"]
    expected = doc(checked(b_expected))
    for ref in (prior["private_B_receipt"],prior["verified_readback"]):
        checked(ref)
    b_pinned = [p for p in expected.values() if isinstance(p,dict) and p.get("path") == str(b_receipt)]
    need(not b_pinned or b_pinned == [pin(b_receipt)], "Frozen B input receipt drift")
    budget = doc(s.b_home / "execution_scope.json")["budgets"]
    need(sum(p["bytes"] for p in exact_parts) <= budget["encoded_prepared"], "Approved A frame bytes exceed B budget")
    precedent = doc(PRECEDENT / "A_SUPPLEMENT_PLAN.json")
    for role in ("source_template","adapter"):
        checked(precedent[role])
    return {
        "scope":s.id,"bucket":s.bucket,"year":s.year,"keys_count":len(extra),"keys":[list(key) for key in sorted(extra)],
        "source_ids":source_ids,"per_native":per,"caps":caps,"exact_prepared_parts":exact_parts,
        "exact_frame_count":len(selected_windows),"public_reference_pins":base["public_reference_pins"],
        "original_readset":source_ref,"input_index":source["input_index"],
        "original_B_receipt_preserved":pin(b_receipt),"original_B_scope_preserved":b_ref,
        "original_B_expected":b_expected,"original_A_plan":a_ref,
        "adapter":precedent["adapter"],"source_template":precedent["source_template"],
        "prior_B_check_receipt":prior["private_B_receipt"],"prior_B_check_verification":prior["verified_readback"],
        "prior_retained_ready":prior["historical_ready"],"original_plan":prior["old_plan"],
        "original_entry":prior["original_frozen_adapter"],"parts":prior["production_parts"],
        "frozen_B_native_input_budget":budget,"fixed_tolerance":FROZEN_TOLERANCE,
        "scope_counts":{"original_A":len(a_keys),"original_B":len(b_keys),
                        "A_intersection_B":len(a_keys & b_keys),"union":len(a_keys | b_keys)},
        "hashes":{"original_A":key_sha(a_keys),"original_B":key_sha(b_keys),
                  "A_minus_B":key_sha(extra),"union":key_sha(a_keys | b_keys)},
        "run_home":str(home),"effects":False,
    }


def install_read_boundary(s, home, work, plan):
    install_write_boundary(work)
    allowed = {Path(ref["path"]) for ref in plan["exact_prepared_parts"]}
    allowed.update(Path(ref["path"]) for ref in plan["public_reference_pins"].values())
    precedent = PRECEDENT / "native_A/bucket_49/verified_input_v1/input_receipt.json"
    approved = plan["public_reference_pins"]
    for event in doc(precedent)["read_events"]:
        path = Path(event["path"])
        ref = approved.get(path.name)
        if event["lane"] == "own_checkpoint" and ref is not None:
            need((event["bytes"],event["sha256"]) == (ref["bytes"],ref["sha256"]),
                 "Original verified public-reference checkpoint differs from readset")
            allowed.add(path)
    bins = {".parquet",".zip",".gz",".arrow",".feather",".sqlite",".db"}
    def check_open(event, args):
        if event == "open" and not isinstance(args[0], int):
            p = Path(os.fsdecode(args[0])).resolve()
            if p.is_relative_to(ROOT) and p.suffix in bins:
                permitted = p in allowed or any(p.is_relative_to(base) for base in (s.output,s.b_home,home))
                need(permitted, f"Binary input outside exact prepared A and retained output scope: {p}")
    sys.addaudithook(check_open)


def scope_adapter(s, home, work):
    """Reuse the tested comparator and original-B101 adapter with only scope bindings replaced."""
    src = PRECEDENT / "a_supplement_rerun_preflight_check.py"
    binding = doc(PRECEDENT / "A_ENTRY_BINDING_rerun_preflight_check.json")
    checked({"path":str(src),"sha256":binding["new_sha256"]})
    source = src.read_text()
    start = source.index("def old_oracle():")
    end = source.index("\n\ndef run():",start)
    body = source[start:end]
    edits = {
        '"adapter.bootstrap(root,49)"':f'"adapter.bootstrap(root,{s.bucket})"',
        '"b.ACTIVE_BUCKET=49"':f'"b.ACTIVE_BUCKET={s.bucket}"',
        '"mod.original_metadata(r,49,original)"':f'"mod.original_metadata(r,{s.bucket},original)"',
        '"bucket_49"':f'"bucket_{s.bucket:02d}"',
        '"2012"':f'"{s.year}"',
        "671":"732",
        'node = doc(LEGACY / f"{SCOPE}.native_plan.json")\n    original = checked(doc(BASE / "PRECHECK.json")["original_entry"])':
            'node = doc(checked(doc(PLAN)["original_plan"]))\n    original = checked(doc(PLAN)["original_entry"])',
        '"scope": SCOPE, "bucket": 49, "year": 2012, "node": node':
            f'"scope": SCOPE, "bucket": {s.bucket}, "year": {s.year}, "node": node',
        'ready_path = output / "producer_attempts/001/RESULT_READY.json"':
            'ready_path = checked(doc(PLAN)["prior_retained_ready"])',
        'b = doc(BASE / "VERIFIED.json")\n    counts = doc(checked(b["new_receipt"]))["observed"]["counts"]':
            'counts = doc(checked(doc(PLAN)["prior_B_check_receipt"]))["observed"]["counts"]',
        'pin(BASE / "VERIFIED.json")':'doc(PLAN)["prior_B_check_verification"]',
        '    install_write_boundary(WORK)\n':'',
    }
    repeated = {'"2012"':2, "671":3}
    for before,after in edits.items():
        need(body.count(before) == repeated.get(before,1), f"Verified supplement code drift: {before}")
        body = body.replace(before,after)
    ns = {"ast":ast,"Counter":Counter,"hashlib":hashlib,"json":json,"os":os,"Path":Path,"sys":sys,
          "HIST":HIST,"PIPE":PIPE,"B_HOME":s.b_home,"OUT":s.output,"SCOPE":s.id,"PLAN":home/"PLAN.json",
          "WORK":work,"checked":checked,"doc":doc,"need":need,"pin":pin,"save":save}
    exec(compile(body, str(src), "exec"), ns)
    return ns


def check_child(s, home, work, phase):
    plan = doc(home / "PLAN.json")
    install_read_boundary(s, home, work, plan)
    receipt = Path(os.environ["PIPELINE_RECEIPT"])
    need(os.environ["PIPELINE_TASK_ID"] == s.id and os.environ["PIPELINE_RUN_MODE"] == "fresh"
         and receipt.is_relative_to(work / phase), "Supplementary native task identity")
    scope_adapter(s,home,work)["child"](phase)
    owned = work / f"bucket_{s.bucket:02d}"
    receipt_sources = {
        "input":owned/"verified_input_v1/input_receipt.json",
        "expected":owned/"expected_v1/oracle_receipt.json",
        "readback":owned/"expected_v1/readback_receipt.json",
        "compare":work/"VERIFIED.json",
    }
    save(receipt,{"status":"PASS","scope":s.id,"supplement_phase":phase,
                  "private_runtime_identity":os.environ["PIPELINE_TASK_IDENTITY"],
                  "supplement_evidence":pin(receipt_sources[phase]),"plan":pin(home/"PLAN.json"),
                  "formal_B_receipt":False,"effects":False})


def run(s, home, attempt):
    if not (home / "PLAN.json").exists():
        home.mkdir(exist_ok=True)
        save(home / "PLAN.json",create_plan(s,home))
    need(create_plan(s,home) == doc(home / "PLAN.json"), "Prepared plan differs from frozen inputs")
    work = home / f"run_{attempt:03d}"
    scope_adapter(s,home,work)["old_oracle"]()
    work.mkdir()
    (work/"scratch").mkdir()
    os.environ["TMPDIR"]=str(work/"scratch")
    native=module("_wave6_native_supervisor",NATIVE)
    native.ID,native.ATTEMPT=s.id,attempt
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
        signal.signal(sig,native.stop)
    base=doc(WAVE5 / s.id / "NODE.json")
    resources=base["check_resource"]
    bindings={}
    with (work/"private-supplement.lock").open("xb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for phase in PHASES:
            control=work/phase
            control.mkdir()
            native.HERE=control
            command=[sys.executable,"-B","-u",str(Path(__file__).resolve()),"child",s.id,str(attempt),phase]
            task=base["task"] | {"cwd":str(work),"outputs":[str(work)],"check_command":command}
            binding={"base_B_node":pin(WAVE5 / s.id / "NODE.json"),"plan":pin(home/"PLAN.json"),
                     "entry":pin(Path(__file__)),"phase":phase,"attempt":attempt,"task":task}
            node=base | {"task":task,"check_resource":resources,"identity":digest(binding)}
            save(control/"NODE.json",node | {"supplement_binding":binding})
            path=native.phase(control/"state",node,"check",lease.fileno())
            ref=pin(path)
            actual=exit_readback(path.with_name("exit.json"),node,"check_command")
            need(doc(path)["private_runtime_identity"]==node["identity"],"Native receipt runtime mismatch")
            bindings[phase]={"receipt":ref,"exit":actual,"node":pin(control/"NODE.json")}
    save(work/"TERMINAL.json",{"scope":s.id,"status":"PASS","phases":bindings,
                               "verified":pin(work/"VERIFIED.json"),"attempt":attempt})


def main():
    mode, scope, *args = sys.argv[1:]
    need(scope in ORDER, "Exact delegated bucket-year")
    s = Scope(scope)
    home = HERE / scope
    if mode == "prepare":
        plan = create_plan(s, home)
        home.mkdir(exist_ok=True)
        out = home / "PLAN.json"
        if out.exists():
            need(plan == doc(out), "Stored plan differs")
        else:
            save(out,plan)
        work = home / "preflight"
        scope_adapter(s,home,work)["old_oracle"]()
        print(json.dumps({"counts":plan["scope_counts"],"prepared_parts":len(plan["exact_prepared_parts"]),
                          "prepared_bytes":sum(p["bytes"] for p in plan["exact_prepared_parts"])}))
    else:
        attempt = int(args[0])
        need(attempt >= s.check+1, "Use a new independent check index")
        if mode == "run":
            run(s,home,attempt)
        else:
            need(mode=="child" and args[1] in PHASES,"Unknown native phase")
            check_child(s,home,home/f"run_{attempt:03d}",args[1])


if __name__ == "__main__":
    main()
