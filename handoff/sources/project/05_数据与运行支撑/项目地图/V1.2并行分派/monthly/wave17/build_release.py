"""Pin the exact deployed runtime, two original interfaces and this coordinator."""
import json
from pair_parent import HERE, LANES, MONTHLY, RELEASE, checked, pin, read, need, seal

PINS={
    "pair_configuration":("monthly/wave16/PAIR_CONFIGURATION.json",
                         "154dac810c8b523e33e2ac5ba89a679dbee745cf6e2540e173ca5e8efa69055a"),
    "daily_prepare":("daily6/wave8/pair_day52.py",
                     "bccac6c35cb7a1c11549504d70558974a92b9696dd3adf37b753fd461780f359"),
}
def main():
    sources={name:pin(LANES/path) for name,(path,expected) in PINS.items()}
    for name,(_,expected) in PINS.items():
        need(sources[name]["sha256"]==expected,"SOURCE_CHANGED "+name)
    pair=read(checked(sources["pair_configuration"]))
    kit=pair["installed_version"]
    for k in ("entry","manifest","scheduler"):
        checked(kit[k])
    wave7=read(MONTHLY/"wave7/RESULT.json")
    sources["frozen_month_verify"]=wave7["runner"]
    checked(sources["frozen_month_verify"])
    for key,name in (("parent","pair_parent.py"),("month_worker","month_worker.py"),("synthetic_child","synthetic_child.py")):
        sources[key]=pin(HERE/name)
    for name in ("MONTHLY_CONTROL.json","PAIR_CONFIGURATION.json"):
        need((MONTHLY/"wave16"/name).is_file(),"WAVE16_PROOF_MISSING")
    print(json.dumps(seal(RELEASE,{"schema":"MONTH_DAILY_PAIR_PARENT_V1","source":sources,"installed":kit,
                                    "formal_slot_issued":False,
                                    "allowed_artifact_scope":["isolated synthetic","controller-authorized future exact pair"]}),
                       ensure_ascii=False))
if __name__=="__main__":
    main()
