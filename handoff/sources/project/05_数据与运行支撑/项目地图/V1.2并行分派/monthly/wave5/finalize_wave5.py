"""Read back and pin the completed MONTH61 Wave 5 handoff."""
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import sys

from check_batch import HERE, ORDER, ROOT, SEGMENTS, Scope, checked, doc, need, pin, save
from compatibility import build_record, publisher


def result():
    rehearsal = doc(HERE / "compatibility.log")
    candidate = doc(checked(rehearsal["candidates"]))
    proof = doc(checked(rehearsal["proof"]))
    scan = doc(HERE / "INVENTORY_SCAN.json")
    writer = publisher()
    live = writer.shared.snapshot(writer.shared.CTL)
    l = writer.L
    live_axis = __import__("json").loads(live["raw"][l.PROGRESS])[writer.shared.AXIS]
    need(live_axis == proof["initial"] == scan["official_axis"], "Formal MONTH61 progress changed")
    need({n:l.sha(payload) for n,payload in live["raw"].items()} == proof["source_before_sha256"],
         "Live source differs from rehearsed ledger cut")
    need(candidate == [build_record(Scope(key), writer) for key in ORDER]
         and proof["candidates"] == rehearsal["candidates"]
         and writer.changes(writer.shared.CTL, live, candidate)[0] == list(ORDER),
         "Candidate bytes disagree with the real present acceptance conditions")
    need(proof["replay_added"] == [] and proof["original_journal_recovered"] == list(ORDER)
         and proof["conflict_tested"] == list(ORDER)
         and (proof["copied"]["accepted_bucket_years"], proof["copied"]["accepted_keys"]) ==
             (644, 18_595_240), "Wrong private ledger readback")

    rel = str(HERE.relative_to(ROOT))
    python = ".venv-qlib/bin/python -B"
    cmd = lambda file, args: f'{python} "{rel}/{file}" {args}'
    rows = []
    for record in candidate:
        s = Scope(record["scope"])
        pre = doc(s.local / "PRECHECK.json")
        verified = doc(s.local / "VERIFIED.json")
        retained = pre["retained"]
        ready = doc(checked(retained["production_ready"]))
        plan = doc(checked(ready["plan"]))
        b_scope = s.b_home / "prespecified_scope.json"
        b = doc(b_scope)["years"][str(s.year)]
        a_keys = {(month, n, key, "raw") for month, natives in plan["independent_sample"]["by_month"].items()
                  for n in natives for key in plan["exact_scope"]["source_ids"]}
        b_keys = {tuple(k) for k in b["sample"]}
        need(len(a_keys) == plan["independent_sample"]["keys"] and len(b_keys) == record["independent_samples"],
             "A and B fixed coordinate counts disagree")
        coverage = {
            "A_fixed_keys":len(a_keys), "B_fixed_keys":len(b_keys), "A_intersect_B":len(a_keys & b_keys),
            "A_only_unchecked_in_wave5":len(a_keys - b_keys),
            "A_plan":ready["plan"],"B_prespecified":pin(b_scope),
        }
        if s.mode == "checkpoint":
            original_coverage = SEGMENTS / "SAMPLE_COVERAGE.json"
            need(set(map(tuple,doc(original_coverage)["A_not_B"])) == a_keys - b_keys, "A gap disagrees with original audit")
            coverage["historical_A_gap"] = pin(original_coverage)
        readset = s.receipts / "month61_readset.json"
        need(verified["B_summary"]["differences"] == {"structure":0,"sample":0}
             and verified["raw_market_opens"] == 0
             and (HERE / f"{s.id}.retry.exit").read_text().strip() == "0"
             and (HERE / f"{s.id}.exit").read_text().strip() == "1"
             and Path(doc(readset)["actual_files"][0]["path"]).is_absolute(), "Native result or wrapper evidence changed")
        rows.append({
            "scope":s.id,"status":"PASS","command":cmd("check_batch.py",f"run {s.id}"),
            "wrapper_exit":0,"wrapper_exit_file":pin(HERE / f"{s.id}.retry.exit"),
            "wrapper_log":pin(HERE / f"{s.id}.retry.log"),
            "initial_preflight_attempt":{
                "exit":1,"native_started":False,"wrapper_exit_file":pin(HERE / f"{s.id}.exit"),
                "wrapper_log":pin(HERE / f"{s.id}.log"),
                "corrected_field":"retained initial pin path" if s.mode=="checkpoint" else "frozen inventory overlay field",
            },
            "production_parts":retained["production_parts"],
            "historical_ready":retained["production_ready"],"old_plan":retained["original_node"],
            "old_native_compute":retained["retained_compute_exit"],
            "old_check":pre["older_check"],"original_frozen_adapter":retained["original_entry"],
            "production_member_evidence":pin(s.local / "PRECHECK.json"),
            "frozen_B_expectation_ready":pre["expected_pin"],"actual_readset":pin(readset),
            "private_node":pin(s.local / "NODE.json"),"private_check":verified["new_exit"],
            "private_B_receipt":verified["B_raw_receipt"],"B_diff_report":verified["B_report"],
            "verified_readback":pin(s.local / "VERIFIED.json"),"B_coverage":verified["B_summary"],
            "B_full_key_sha256":record["full_key_sha256"],"B_sample_key_sha256":record["sample_key_sha256"],
            "binary_payload_bytes":verified["encoded_current_payload_bytes"],"A_sample_scope":coverage,
        })

    return {
        "status":"PASS","formed_at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "clickup_task_keys":["02:F03-03"],"scope":"MONTH61 retained annual production and frozen B independent checks",
        "discovery":{
            "command":cmd("check_batch.py","scan"),"exit":0,"receipt":pin(HERE / "INVENTORY_SCAN.json"),
            "ready_markers_examined":scan["matched_ready_files"],"eligible_scopes":list(ORDER),
            "third_eligible_ready_scope":False,
        },
        "runner":pin(HERE / "check_batch.py"),"formal_compatibility":pin(HERE / "compatibility.py"),
        "source_inventory":candidate[0]["inventory"],"verification_rows":rows,
        "total":{"full_structure_keys":sum(r["formal_keys"] for r in candidate),
                 "frozen_B_independent_samples":sum(r["independent_samples"] for r in candidate),
                 "structure_differences":0,"numeric_differences":0,"all_keys_independent_arithmetic":False},
        "posting_compatibility":{
            "regenerate_records":cmd("compatibility.py","record"),
            "rehearse_ledger_copy":cmd("compatibility.py","rehearse"),
            "rehearsal_exit":0,"exit_file":pin(HERE / "compatibility.exit"),"log":pin(HERE / "compatibility.log"),
            "records":rehearsal["candidates"],"transaction_proof":rehearsal["proof"],
            "current_live":{"bucket_years":642,"keys":18_529_909},
            "if_both_posted":{"bucket_years":644,"keys":18_595_240},
            "formal_write":False,"pending_main_independent_review":True,
        },
        "boundary":{"sequential_one_scope_at_a_time":True,"raw_market_payload_opens":0,
                    "legacy_process_resumed":False,"production_recomputed":False,"effects":False,
                    "clickup_write":False,"formal_data_write":False},
        "remaining":[
            "中控按真实目录复验候选，再以原事务登记并读回，随后更新 ClickUp。",
            "原 A 独有样本留待另行安排。两批独验仅证明冻结 B 样本计算与全键结构。",
            "本轮无第三个符合条件的旧完整产物。后续桶年先核缺项和逐年准读。",
        ],
    }


if __name__ == "__main__":
    need(sys.argv[1:] in (["write"],["verify"]),"Use write or verify")
    target = HERE / "RESULT.json"
    record = result()
    if sys.argv[1]=="write":
        save(target, record)
    else:
        prior = doc(target)
        need(record | {"formed_at":prior["formed_at"]} == prior, "Result readback changed")
    print(pin(target))
