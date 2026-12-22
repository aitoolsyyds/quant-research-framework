"""Apply the tested frozen A-minus-B runner to the actual Wave 7 MONTH61 product."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
WAVE5=MONTHLY/"wave5"
WAVE6=MONTHLY/"wave6"
WAVE7=MONTHLY/"wave7"
sys.path.insert(0,str(WAVE5))
from check_batch import HIST, checked, doc, need, pin, save
from compatibility import publisher

SCOPE="month61.34.2024"
HOME=HERE/SCOPE
W7= WAVE7/SCOPE
W7_RECEIPT={"path":str(WAVE7/"RESULT.json"),"sha256":"a7349cd722b31723106e34ee57a300805c27a5c4e4ec09673a558600eabc6eac"}
W6_RECEIPT={"path":str(WAVE6/"RESULT.json"),"sha256":"91cb3df609f7414b05e026808fbf4aa3395f5ebd04986ec9feb7d1d0c4667e11"}
S=SimpleNamespace(id=SCOPE,bucket=34,year=2024,check=1,
                  b_home=HIST/"month61_remaining_preparation/bucket_34",output=W7/"runs"/SCOPE)


def official_record():
    v=publisher()
    snap=v.shared.snapshot(v.shared.CTL)
    events=[json.loads(line) for line in snap["raw"][v.L.EVENTS].splitlines()]
    event,=(e for e in events if SCOPE in (e.get("slots") or []))
    axis=json.loads(snap["raw"][v.L.PROGRESS])[v.shared.AXIS]
    w7=doc(checked(W7_RECEIPT))
    candidate=doc(checked(w7["evidence"]["compatible_record"]))
    need(event["event"]==v.EVENT and event["evidence"]==candidate,"Formal B ledger evidence differs from genuine Wave 7")
    return candidate,{"accepted_bucket_years":axis["accepted_bucket_years"],"accepted_keys":axis["accepted_keys"],
                      "event_sha256":v.L.sha(v.L.wire(event))}


def prior():
    w7=doc(checked(W7_RECEIPT))
    v=doc(checked(w7["evidence"]["verified"]))
    ready=doc(checked(v["ready"]))
    o=doc(checked(w7["native_node"]))
    frozen=doc(checked(v["year_readset"]))
    formal,_=official_record()
    need(formal["receipt"]==v["B_receipt"] and len(v["parts"])==len(ready["commits"])==12
         and v["B_summary"]["differences"]=={"structure":0,"sample":0} and v["B_summary"]["sample_keys"]==1464
         and (v["native_compute"]["exit_code"],v["native_B"]["exit_code"])==(0,0),
         "Wave 7 production or formal B closure differs")
    return {"verification_rows":[{
        "scope":SCOPE,"A_sample_scope":{
            "A_fixed_keys":1464,"B_fixed_keys":1464,"A_intersect_B":793,"A_only_unchecked_in_wave5":671,
            "A_plan":ready["plan"],"B_prespecified":pin(S.b_home/"prespecified_scope.json")
        },
        "B_sample_key_sha256":v["sample_key_sha256"],"B_full_key_sha256":v["full_key_sha256"],
        "historical_ready":v["ready"],"private_B_receipt":v["B_receipt"],"verified_readback":w7["evidence"]["verified"],
        "frozen_B_expectation_ready":frozen["frozen_B_expected"],"old_plan":o["isolated_binding"]["frozen_original_node"],
        "original_frozen_adapter":o["isolated_binding"]["frozen_entry"],"production_parts":12,
    }]}


def independent_adapter():
    evidence=doc(checked(W6_RECEIPT))["sources"]["scope_runner"]
    source=checked(evidence).read_text()
    body=source[source.index("def key_sha("):source.index("\n\ndef main():")]
    replacements={
        "len(extra) == 732":"len(extra) == 671",
        '"671":"732"':'"671":"671"',
        'WAVE5 / s.id / "NODE.json"':'W7 / f"{s.id}.native_plan.json"',
    }
    for old,new in replacements.items():
        need(body.count(old)==(2 if old.startswith("WAVE5") else 1),f"Frozen Wave 6 adapter drift: {old}")
        body=body.replace(old,new)
    prefix=source[:source.index("def frozen_wave5():")]
    ns={"__file__":str(Path(__file__).resolve()),"W7":W7,"frozen_wave5":prior}
    exec(compile(prefix+body,evidence["path"],"exec"),ns)
    return ns


def main():
    op,*args=sys.argv[1:]
    a=independent_adapter()
    if op=="prepare":
        plan=a["create_plan"](S,HOME)
        HOME.mkdir(exist_ok=True)
        p=HOME/"PLAN.json"
        if p.exists():
            need(doc(p)==plan,"Stored supplemental plan changed")
        else:
            save(p,plan)
        a["scope_adapter"](S,HOME,HOME/"preflight")["old_oracle"]()
        print(json.dumps({"plan":pin(p),"samples":plan["scope_counts"],"new":plan["keys_count"],
                          "prepared_parts":len(plan["exact_prepared_parts"])}))
    elif op=="run":
        attempt,=map(int,args)
        need(attempt>=2,"Supplement check must use a new attempt")
        a["run"](S,HOME,attempt)
    elif op=="child":
        scope,attempt,phase=args
        need(scope==SCOPE and phase in a["PHASES"],"Invalid exact supplemental scope")
        a["check_child"](S,HOME,HOME/f"run_{int(attempt):03d}",phase)
    else:
        raise SystemExit("Use prepare or run ATTEMPT")


if __name__=="__main__":
    main()
