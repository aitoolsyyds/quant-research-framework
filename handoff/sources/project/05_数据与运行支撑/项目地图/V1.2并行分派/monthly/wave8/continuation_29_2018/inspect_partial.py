"""Read close legacy checkpoints and identify why they cannot be adopted as complete."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent.parent/"wave5"))
from check_batch import HIST, LEGACY, checked, doc, need, pin, save
from processes import process_identity

SCOPES=("month61.41.2012","month61.54.2019")


def sha_evidence():
    scan=HERE/"EXISTING_PRODUCTION_AUDIT.json"
    rows=[]
    for scope in SCOPES:
        source,=(v for v in doc(scan)["other_retained_partial_controls"] if v["scope"]==scope)
        p=Path(source["historical_root"])
        need(p==LEGACY/"runs"/scope and len(source["missing_parts"])==2,"Target close legacy checkpoint changed")
        native=LEGACY/"native_state/attempts"/scope/"compute-001"
        launch=doc(native/"adapter_launched.json")
        ps=subprocess.check_output(["ps","-ww","-p",str(launch["pid"]),"-o","pid,ppid,pgid,stat,command"],text=True)
        fields=ps.splitlines()[1].split(maxsplit=4)
        need(fields[3].startswith("T") and scope in fields[4] and
             process_identity(launch["pid"])==(launch["pgid"],launch["start_identity"]),
             "Original producer state differs")
        need(not (native/"exit.json").exists() and not list((p/"producer_attempts").glob("*/RESULT_READY.json")),
             "Original producer has a new terminal marker")
        checked_payloads=[]
        identities=set()
        for part,e in source["matched_parts"].items():
            bound=doc(checked(e["commit"]))
            identities.add(bound["identity"])
            need(bound["part"]==part and bound["keys"]==e["keys"],"Retained commit metadata changed")
            for ref in list(bound["files"].values())+bound["coordinate_pins"]:
                file=checked(ref)
                need(file.is_relative_to(p),"Legacy payload outside the retained output")
                checked_payloads.append(ref)
        need(len(identities)==1,"Mixed retained production identities")
        b,y=map(int,scope.split(".")[1:])
        expected=HIST/"month61_remaining_preparation"/f"bucket_{b:02}"/"EXPECTED_READY.json"
        frozen=doc(expected)["years"][str(y)]
        need(frozen["full_keys"]==source["full_expected_keys"],"Retained B full structure axis differs")
        rows.append({
            "scope":scope,"native_supervisor_pid":launch["pid"],"native_adapter_pid":launch["adapter_pid"],
            "native_process_state":fields[3],"native_receipt":pin(native/"adapter_launched.json"),
            "native_exit_observed":False,"ready_marker":False,"matched_retained_keys":source["matched_structural_keys"],
            "full_expected_keys":source["full_expected_keys"],"missing_parts":source["missing_parts"],
            "native_frozen_B_summary":frozen,"native_frozen_B_expectation":pin(expected),
            "unique_payload_refs_verified":list({r["path"]:r for r in checked_payloads}.values()),
            "read_only_adoption":False,
        })
    return {"at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),"scope":"Read-only close old MONTH61 shards",
            "original_controls":pin(scan),"rows":rows,"old_signal_sent":False,"recomputed":False,"formal_write":False}


if __name__=="__main__":
    out=HERE/"LEGACY_PARTIAL_READBACK.json"
    save(out,sha_evidence())
    print(json.dumps(pin(out),ensure_ascii=False))
