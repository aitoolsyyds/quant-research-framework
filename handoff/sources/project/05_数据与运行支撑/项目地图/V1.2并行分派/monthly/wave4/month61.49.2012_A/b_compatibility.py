"""Verify the real split-layout B receipts and rehearse the unchanged writer on a copy."""
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from tempfile import mkdtemp
from zoneinfo import ZoneInfo
import json
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "wave3"))
from check_retained import (COMPUTE, OLD_ATTEMPT, OUT, PIPE, PRIVATE, READY, SCOPE,
                            original_node, production_proof)
from finalize import exit_readback
from resume_monthly import checked, doc, module, need, pin, save

PUBLISHER = PIPE / "validation/month61_annual_posting_v2/post.py"
PUBLISHER_SHA = "cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f"
B_FOLDER = PRIVATE / "state/attempts" / SCOPE / "check-002"


def writer():
    checked({"path":str(PUBLISHER),"sha256":PUBLISHER_SHA})
    return module("_unchanged_annual_publisher", PUBLISHER)


def actual_native(p, node, phase, attempt):
    e = doc(p)
    need(e["phase"] == phase and e["attempt"] == attempt and e["mode"] == "fresh"
         and e["reconciled_orphan"] is False, "Exact native phase, attempt and mode required")
    actual = exit_readback(p,node,"command" if phase == "compute" else "check_command")
    return {"exit":actual["receipt"],"pid":actual["adapter_pid"],"wall_seconds":actual["seconds"]}


def build_record():
    """Return the original writer's B schema using existing receipts at their actual paths."""
    v = writer()
    old, runtime, _, runtime_pin = original_node()
    known, _ = production_proof(old,runtime,runtime_pin)
    private_node = doc(PRIVATE/"NODE.json")
    precheck = doc(PRIVATE/"PRECHECK.json")
    binding = private_node["private_binding"]
    from contracts import digest

    need(digest(binding) == private_node["identity"] and
         binding["source_runtime"] == runtime_pin and
         binding["old_logical_identity"] == old["identity"] and
         binding["frozen_retained_compute"] == known["receipt"] and
         binding["task"] == private_node["task"] and binding["attempt"] == 2,
         "Fresh private check binding to settled old logical computation")
    checked(binding["adapter"])
    need(private_node["task"]["outputs"] == old["task"]["outputs"] == [str(OUT)]
         and private_node["execution_scope"] == old["execution_scope"]
         and private_node["check_resource"] == runtime["check_resource"]
         and private_node["task"]["id"] == old["task"]["id"] == SCOPE,
         "Private check used different frozen scope")
    native = {
        "compute":actual_native(COMPUTE/"exit.json",runtime,"compute",1),
        "check":actual_native(B_FOLDER/"exit.json",private_node,"check",2),
    }
    need(native["compute"]["exit"] == precheck["original_compute"]["receipt"]
         and not (OLD_ATTEMPT/"check-001/receipt.json").exists(),
         "Unexpected shadow receipt at the paused historical attempt")
    rpath = B_FOLDER/"receipt.json"
    r = doc(rpath)
    proof = doc(PRIVATE/"VERIFIED.json")
    need(proof["new_receipt"] == pin(rpath) and proof["source_old_ready"] == pin(READY) and
         proof["new_check"]["receipt"] == native["check"]["exit"], "Wave 3 final readback binding mismatch")
    inv, inv_pin = v.shared.doc(v.shared.INVENTORY,v.shared.INV_SHA)
    row, = (a for a in inv["rows"] if (a["bucket"],a["year"]) == (49,2012))
    need(row["route"] == "WAIT_B101_EXPECTATION_AND_ADOPTION"
         and row["overlay_keys"] == 0 and not row["official_receipts"], "Frozen B axis is not the original candidate")
    counts = {
        "structure":{"mode":"full","checked":row["keys"],"expected":row["keys"],"differences":0},
        "numeric":{"mode":"prespecified_sample","checked":row["source_expectation_keys"],
                   "expected":row["source_expectation_keys"],"differences":0},
    }
    sc = r["scope"]
    need(r["task_id"] == SCOPE and r["task_identity"] == old["identity"] and
         r["status"] == "passed" and r["complete"] is True and r["observed"]["counts"] == counts,
         "Private B receipt scope, old logical identity or coverage mismatch")
    need(sc["family"] == "MONTH61" and (sc["bucket"],sc["year"]) == (49,2012)
         and sc["stage"] == "calculation_correctness_only" and sc["efficacy_authorized"] is False
         and sc["full_key_sha256"] == row["full_key_sha256"]
         and sc["sample_key_sha256"] == row["source_expectation_keys_sha256"]
         and r["comparison"]["passed"] is True
         and r["comparison"]["abs"] == 1e-12 and r["comparison"]["rel"] == 1e-10,
         "Original key selection, comparison tolerance or stage changed")
    evidence = r["observed"]["pins"] + r["artifacts"]
    for ref in evidence:
        checked(ref)
    evidence_hashes = {ref["path"]:ref["sha256"] for ref in evidence}
    for retained in (native["compute"]["exit"],pin(READY)):
        need(evidence_hashes.get(retained["path"]) == retained["sha256"],"B checker did not cite retained actual compute")
    return {
        "scope":SCOPE,"formal_keys":row["keys"],"independent_samples":row["source_expectation_keys"],
        "acceptance":pin(rpath),"inventory":inv_pin,"receipt":pin(rpath),"native":native,
        "full_key_sha256":sc["full_key_sha256"],"sample_key_sha256":sc["sample_key_sha256"],
        "all_keys_independent_arithmetic":False,"effects":False,
    }


def exercise(original, record, destination):
    """Use original recovery journal and locking on a cut from the real ledger only."""
    s, l = original.shared, original.L
    before = s.snapshot(s.CTL)
    ctl = destination/"ledger_copy"
    scratch = destination/"transaction"
    ctl.mkdir()
    for name in l.NAMES:
        (ctl/name).write_bytes(before["raw"][name])
    initial = json.loads(before["raw"][l.PROGRESS])
    count = initial[s.AXIS]["accepted_bucket_years"]
    keys = initial[s.AXIS]["accepted_keys"]
    need(original.changes(ctl,before,[record])[0] == [SCOPE],"Scope already present")
    interrupted = "COPY_TEST_AFTER_EVENT_BEFORE_PROGRESS_REPLACE"
    def stop(name):
        if name == l.PROGRESS:
            raise RuntimeError(interrupted)

    try:
        original.publish(ctl,[record],work=scratch,hook=stop)
    except RuntimeError as e:
        need(str(e)==interrupted and (scratch/"active.json").is_file(),"Wrong interruption point")
    else:
        raise AssertionError("Expected copy-only interruption")
    need((ctl/l.EVENTS).read_bytes()!=before["raw"][l.EVENTS] and
         (ctl/l.PROGRESS).read_bytes()==before["raw"][l.PROGRESS],"Interruption did not straddle intended steps")
    first = original.publish(ctl,[record],work=scratch)
    settled = s.snapshot(ctl)
    need(first["added"]==[] and first["recovered"]==[SCOPE] and
         not (scratch/"active.json").exists(),"Original journal did not recover exactly one slot")
    replay=original.publish(ctl,[record],work=scratch)
    need(replay["added"]==[] and s.snapshot(ctl)==settled,"Repeat changed copied ledger")
    faulty=deepcopy(record)
    faulty["sample_key_sha256"]="0"*64
    try:
        original.publish(ctl,[faulty],work=scratch)
    except ValueError as exc:
        need(str(exc)=="ANNUAL_PRIOR_EVIDENCE_DRIFT","Wrong conflicting record rejection")
        conflict=str(exc)
    else:
        raise AssertionError("Changed evidence accepted")
    need(s.snapshot(ctl)==settled,"Conflict changed the copied ledger")
    events=settled["raw"][l.EVENTS]
    suffix=events[len(before["raw"][l.EVENTS]):].splitlines()
    event,=map(json.loads,suffix)
    need(event["event"] == original.EVENT and event["slots"] == [SCOPE] and
         event["evidence"]==record,"Written event not identical to B acceptance candidate")
    final=json.loads(settled["raw"][l.PROGRESS])
    need((final[s.AXIS]["accepted_bucket_years"],final[s.AXIS]["accepted_keys"])==(count+1,keys+record["formal_keys"]),
         "Original publisher aggregate mismatch")
    need(settled["raw"][l.INDEX]==before["raw"][l.INDEX] and
         {k:v for k,v in final.items() if k!=s.AXIS}=={k:v for k,v in initial.items() if k!=s.AXIS},
         "Non-monthly copied state changed")
    need(s.snapshot(s.CTL)==before,"Production snapshot changed during dry run")
    return {
        "scope":SCOPE,"exact_write_on_ledger_copy":True,"formal_write":False,
        "initial":{"bucket_years":count,"keys":keys},
        "after_one_addition":{"bucket_years":count+1,"keys":keys+record["formal_keys"]},
        "original_journal_recovered":first["recovered"],"replay_added":replay["added"],"conflicting_evidence":conflict,
        "source_before_sha256":{n:l.sha(raw) for n,raw in before["raw"].items()},
        "settled_copy_pins":{n:pin(ctl/n) for n in l.NAMES},"unchanged_other_axes":True,
        "production_before_after_matched":True,
    }


def main():
    require_mode = sys.argv[1:]
    need(require_mode in (["record"],["rehearse"]),"Use record or rehearse")
    record = build_record()
    if require_mode==["record"]:
        print(json.dumps(record,ensure_ascii=False,sort_keys=True,indent=2))
        return
    v=writer()
    now=Path(mkdtemp(prefix="b-copy-",dir=HERE))
    save(now/"B_RECORD.json",record)
    proof=exercise(v,record,now)
    need(build_record()==record,"B verifier output is not reproducible")
    save(now/"TRANSACTION_PROOF.json",proof | {
        "candidate":pin(now/"B_RECORD.json"),"writer":pin(PUBLISHER),
        "at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
    })
    print(json.dumps({"candidate":pin(now/"B_RECORD.json"),
                      "transaction_proof":pin(now/"TRANSACTION_PROOF.json"),
                      "source_baseline":proof["initial"],"ledger_copy":proof["after_one_addition"]},
                      ensure_ascii=False))


if __name__=="__main__":
    main()
