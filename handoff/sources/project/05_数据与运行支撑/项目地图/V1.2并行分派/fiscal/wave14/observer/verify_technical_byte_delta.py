"""Reconstruct and replay the observed unrelated technical ledger append byte for byte."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace

import recover_terminal as rec


def main():
    a=rec.a
    failure=a.read(rec.DRIFT)
    drift=failure["response"]
    event=drift["proved_unrelated_prefix_delta"]
    record=event["record"]
    intake=a.checked(record["intake"])
    technical=intake.parent.parent
    assert technical==rec.r.HOME.parents[1]/"technical/wave10"
    receipt=intake.parent/"FORMAL_CONTROLLER_ACCEPTANCE.json"
    closure=a.read(receipt)
    posted=a.read(a.checked(closure["first"]))
    replay=a.read(a.checked(closure["replay"]))
    assert closure["status"]=="PASS_TECH265_VERSIONED_SECURITY_YEAR_FORMAL"
    assert closure["true_fiscal_next_launch"]==a.pin(rec.r.HOME/"moderator_native_handoff_1557/LAUNCH.json")
    assert posted["added"]==[event["security_year"]] and posted["official_write"] and posted["recovered"]==[]
    assert replay["added"]==[] and not replay["official_write"] and replay["recovered"]==[]
    assert posted["axis"]==replay["axis"] and posted["axis"]["accepted_security_years"]=={event["security_year"]:record}
    assert posted["complete_bucket_year_keys_delta"]==posted["structure_keys_delta"]==0
    source=technical/"transaction.py"
    sys.path.insert(0,str(technical))
    try:
        spec=spec_from_file_location("_wave14_actual_technical_replay_readonly",source)
        tx=module_from_spec(spec)
        spec.loader.exec_module(tx)
    finally:
        sys.path.pop(0)
    L=tx.L
    close={name:rec.exact_prefix(drift["closing_files"][name]) for name in L.NAMES}
    progress=json.loads(close[L.PROGRESS])
    live_axis=progress.pop(tx.AXIS)
    assert live_axis==posted["axis"]
    begin={L.INDEX:close[L.INDEX],L.EVENTS:rec.exact_prefix(drift["admission_files"][L.EVENTS]),
           L.PROGRESS:L.wire(progress)}
    assert all(len(begin[name])==drift["admission_files"][name]["bytes"] and
               L.sha(begin[name])==drift["admission_files"][name]["sha256"] for name in L.NAMES)
    timed=SimpleNamespace(INDEX=L.INDEX,EVENTS=L.EVENTS,PROGRESS=L.PROGRESS,wire=L.wire,now=lambda:event["at"])
    changes=FunctionType(tx.changes.__code__,tx.changes.__globals__ | {"L":timed})
    key=event["security_year"]
    # The event sorts keys. The progress writer preserves the original record's field order.
    wire_record=live_axis["accepted_security_years"][key]
    assert wire_record==record
    added, after=changes(None,{"raw":begin},[wire_record])
    assert added==[key] and after==close
    assert changes(None,{"raw":after},[wire_record])==([],{})
    assert json.loads(after[L.PROGRESS])==progress|{tx.AXIS:posted["axis"]}
    assert after[L.EVENTS][len(begin[L.EVENTS]):]==tx.encode(event)+b"\n"
    output=rec.home/"TECHNICAL_TRANSACTION_BYTE_REPLAY.json"
    a.save(output,{"status":"PASS_ORIGINAL_TECHNICAL_PURE_TRANSACTION_EXACT_THREE_FILE_HASH_REPLAY",
        "at":a.now(),"scope":rec.r.SCOPE,"technical_security_year":key,"preserved_fiscal_index":drift["unchanged_fiscal_index"],
        "actual_parent_publication_failure":a.pin(rec.DRIFT),"technical_formal_closure":a.pin(receipt),
        "technical_original_post":closure["first"],"technical_original_duplicate_replay":closure["replay"],
        "technical_intake":a.pin(intake),"technical_changes_code":a.pin(source),"original_journal_code":a.pin(Path(L.__file__)),
        "exact_admission_before_bytes_sha256":{name:L.sha(body) for name,body in begin.items()},
        "exact_final_closing_bytes_sha256":{name:L.sha(body) for name,body in after.items()},
        "only_progress_axis_changed":tx.AXIS,"event_suffix_bytes":len(after[L.EVENTS])-len(begin[L.EVENTS]),
        "event_suffix_sha256":L.sha(after[L.EVENTS][len(begin[L.EVENTS]):]),"event_suffix_exact_original_serialization":True,
        "simulated_original_changes_replay_added":[],"replayed_in_memory_only":True,
        "formal_ledger_written":False,"shared_heavy_flock_acquired":False})
    print(json.dumps(a.pin(output),ensure_ascii=False))


if __name__=="__main__":
    main()
