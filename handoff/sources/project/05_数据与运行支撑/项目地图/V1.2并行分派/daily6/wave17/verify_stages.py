"""Run the private six-stage V3 readiness regression for Day59."""
from hashlib import sha256
from pathlib import Path

source = Path(__file__).resolve().parents[1]/"wave15/verify_stages.py"
original = source.read_bytes()
assert sha256(original).hexdigest()=="ba127eb190e4b04579b2d35cf80e30b4a7d7cddbef2a74c57121b9f81f481d24"
program = original.decode()


def stage_interface(L, month):
    interface = month/"PAIR_INTERFACE.json"
    if interface.is_file():
        return L.W.checked(L.S.pin(interface))
    control = L.W.checked(L.S.pin(month/"MONTH_CONTROL.json"))
    previous = L.W.checked(L.S.pin(month.with_name("wave27")/"PAIR_INTERFACE.json"))
    assert previous["installed"]==control["installed"]
    assert L.W.checked(control["native_empty_plan"])["native_exit"]==0
    return {"monthly":control["month"],"installed":control["installed"],
            "original_parent_source":previous["original_parent_source"],"fixture_only":True}


for before,after in (("import launch57 as L","import launch59 as L"),
                     ("synthetic-daily-57-stage-gate","synthetic-daily-59-stage-gate"),
                     ('m = L.W.checked(L.S.pin(MONTH/"PAIR_INTERFACE.json"))','m = stage_interface(L,MONTH)'),
                     ('target = HERE/"V3_SIX_PHASE_GATE.json"','target = HERE/"V3_SIX_PHASE_GATE.json"\n'
                      '    if target.exists():\n        target = root/"V3_SIX_PHASE_GATE.json"')):
    assert program.count(before)==1
    program=program.replace(before,after)
exec(compile(program,__file__+":pinned_stage_successor","exec"))
