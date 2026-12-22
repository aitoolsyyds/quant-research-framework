"""Prove the two actual nonfiscal additions by recovering the earlier exact 108-month snapshot."""
import json
from pathlib import Path

from capture_baselines import HOME,WAVE,r,previous,match

AXES={"other39-daily6.58.2023":"OTHER39_daily6_formal_axis_current",
      "month61.33.2016":"MONTH61_formal_axis_current"}


def main():
    a=r.A
    prior=previous()
    L=prior.L
    capture_path=HOME/"BASELINE_CAPTURE.json"
    capture=a.read(capture_path)
    current={name:L.read(a.checked(ref)) for name,ref in capture["fixtures"]["actual108"].items()}
    before_106=a.read(a.checked(capture["fixtures"]["historical106"][L.PROGRESS]))
    request=WAVE.parents[1]/"monthly/wave27/controller_runs/moderator_after_fiscal201810_11/REQUEST.json"
    pair=a.read(request)
    assert pair["pair"]==list(AXES)
    original=pair["request_formal"]
    assert Path(original["ledger"]["path"])==prior.CONTROL/L.EVENTS
    assert Path(original["progress"]["path"])==prior.CONTROL/L.PROGRESS
    prefix=current[L.EVENTS][:original["ledger"]["bytes"]]
    assert prefix.endswith(b"\n") and current[L.EVENTS].startswith(prefix)
    events=[json.loads(row) for row in current[L.EVENTS][len(prefix):].splitlines()]
    assert [e["slots"] for e in events]==[[slot] for slot in AXES]
    assert [e["event"] for e in events]==["OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1","MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2"]
    latest=json.loads(current[L.PROGRESS])
    older=latest|{axis:before_106[axis] for axis in AXES.values()}
    assert set(older)==set(latest) and all(older[axis]!=latest[axis] for axis in AXES.values())
    earlier={L.INDEX:current[L.INDEX],L.EVENTS:prefix,L.PROGRESS:L.wire(older)}
    expected={L.INDEX:capture["actual_formal_108_source_files"][L.INDEX],L.EVENTS:original["ledger"],L.PROGRESS:original["progress"]}
    match(earlier,expected)
    assert L.read(a.checked(events[0]["evidence"]))
    assert L.read(a.checked(events[1]["evidence"]["acceptance"]))
    folder=HOME/"fixtures/actual108_before_two_other_axes"
    folder.mkdir(exist_ok=False)
    for name,body in earlier.items():
        L.durable(folder/name,body)
    record={"status":"PASS_EXACT_108_FILE_HASHES_AND_ONLY_TWO_NONFISCAL_ADDITIONS","at":a.now(),
            "scope":r.SCOPE,"original_actual_joint_request_before_additions":a.pin(request),
            "earlier_108_fixture":{name:a.pin(folder/name) for name in L.NAMES},
            "earlier_original_file_refs":expected,"latest_108_capture":a.pin(capture_path),
            "actual_later_events":[{key:e[key] for key in ("at","event","slots")} for e in events],
            "actual_later_slots":list(AXES),"changed_progress_axes":list(AXES.values()),
            "fiscal_index_matches_byte_for_byte":True,"fiscal_progress_identical":True,
            "production_lock_opened":False,"formal_ledger_written":False}
    path=HOME/"LEGIT_OTHER_AXIS_ADVANCE.json"
    a.save(path,record)
    print(json.dumps(a.pin(path),ensure_ascii=False))


if __name__=="__main__":
    main()
