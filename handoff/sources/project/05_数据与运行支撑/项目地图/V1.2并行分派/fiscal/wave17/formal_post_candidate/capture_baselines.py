"""Copy the coherent true 108-month ledger and reconstruct the actual preceding 106 snapshot."""
from hashlib import sha256
import json
from pathlib import Path
import sys

HOME=Path(__file__).resolve().parent
WAVE=HOME.parent
sys.path.insert(0,str(WAVE))
import run_pair as r
from wave17_admission import previous


def match(raw,refs):
    assert all(len(body)==refs[name]["bytes"] and sha256(body).hexdigest()==refs[name]["sha256"]
               for name,body in raw.items())


def main():
    a=r.A
    prior=previous()
    L=prior.L
    root,work=prior.CONTROL,prior.JOURNAL
    assert not (work/"active.json").exists(),"ORIGINAL_JOURNAL_ACTIVE_RETRY_READONLY"
    actual={name:L.read(root/name) for name in L.NAMES}
    actual_refs={name:a.pin(root/name) for name in L.NAMES}
    match(actual,actual_refs)
    assert actual=={name:L.read(root/name) for name in L.NAMES} and not (work/"active.json").exists()
    prior_receipt=prior.HOME/"FORMAL_ACCEPTANCE.json"
    prior_formal=a.read(prior_receipt)
    assert (prior_formal["official_months"],prior_formal["official_keys"],prior_formal["repeat_added"])==(108,41_535_018,0)
    assert actual_refs[L.INDEX]==prior_formal["formal_index"]
    progress=json.loads(actual[L.PROGRESS])
    fiscal=progress[L.AXIS]
    assert len(fiscal["accepted_periods"])==108 and fiscal["accepted_keys"]==41_535_018
    assert set(r.PERIODS).isdisjoint(fiscal["accepted_periods"])
    events=[json.loads(row) for row in actual[L.EVENTS].splitlines()]
    watched=["other39-daily6.58.2023","month61.33.2016","month61.36.2016"]
    observed={target:[e for e in events if target in (e.get("slots") or [])
                    or e.get("task_id")==target] for target in watched}
    assert all(len(rows)<=1 for rows in observed.values())

    old_path=prior.R.RUN/"admission.json"
    old=a.read(old_path)
    old_meta=old["readback"]["fiscal_transaction_files"]
    assert (old["readback"]["official_months"],old["readback"]["official_keys"])==(106,40_761_630)
    before_events=actual[L.EVENTS][:old_meta[L.EVENTS]["bytes"]]
    older_fiscal=[e for row in before_events.splitlines() if (e:=json.loads(row)).get("event")==L.EVENT]
    index=json.loads(actual[L.INDEX])
    assert prior.TASK==r.PREVIOUS
    removed=index["pairs"].pop(prior.TASK)
    index["updated_at"]=older_fiscal[-1]["at"]
    assert removed["recovery"]["verification"]==prior.native.check()[1]
    old_raw={L.INDEX:L.wire(index),L.EVENTS:before_events,L.PROGRESS:a.checked(old["progress_raw"]).read_bytes()}
    match(old_raw,old_meta)

    for label,raw in (("actual108",actual),("historical106",old_raw)):
        destination=HOME/"fixtures"/label
        destination.mkdir(parents=True,exist_ok=False)
        for name,body in raw.items():
            L.durable(destination/name,body)
    fixture={label:{name:a.pin(HOME/"fixtures"/label/name) for name in L.NAMES} for label in ("actual108","historical106")}
    wave17=a.read(r.RUN/"admission.json")
    assert wave17["readback"]["fiscal_index"]==actual_refs[L.INDEX]
    assert (wave17["readback"]["official_months"],wave17["readback"]["official_keys"])==(108,41_535_018)
    dst=HOME/"BASELINE_CAPTURE.json"
    a.save(dst,{"status":"PASS_TRUE_108_MONTH_COPY_AND_EXACT_ORIGINAL_106_MONTH_PRECURSOR","at":a.now(),
        "scope":r.SCOPE,"actual_formal_108_source_files":actual_refs,"historical_106_source_files":old_meta,
        "historical_106_original_admission":a.pin(old_path),"fixtures":fixture,"wave17_actual_admission":a.pin(r.RUN/"admission.json"),
        "wave16_formal_acceptance":a.pin(prior_receipt),"selected_other_axis_formal_events":observed,
        "unchanged_exact_original_108_read":True,"original_production_lock_opened":False,"formal_ledger_written":False})
    print(json.dumps(a.pin(dst),ensure_ascii=False))


if __name__=="__main__":
    main()
