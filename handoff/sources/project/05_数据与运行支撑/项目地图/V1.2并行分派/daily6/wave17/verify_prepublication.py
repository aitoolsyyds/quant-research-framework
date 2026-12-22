"""Test the real daily entry and proven parent while the next monthly interface is being published."""
import json
from pathlib import Path
from tempfile import mkdtemp

import verify_interface as fixtures

HERE = Path(__file__).resolve().parent


def main():
    gate_source = fixtures.LANES/"monthly/wave24/queue_gate.py"
    gate = fixtures.at(gate_source,"_original_parent_loader_before_month_publish")
    L = gate.daily_module(gate.pin(HERE/"launch59.py"))
    plan = L.W.checked(L.S.pin(L.PREVIEW))
    binding_ref = L.S.pin(HERE/"PAIR_DAILY_BINDING.json")
    binding = L.W.checked(binding_ref)
    bound = L.prospective_binding()
    assert bound==L.W.checked(binding["daily"]["staging"])
    initial = L.H.raw_formal()
    root = Path(mkdtemp(prefix="v3-fixture-",dir=HERE))
    result = fixtures.refusals(L,root)
    native = fixtures.native_fixtures(L,bound,root)
    selected = fixtures.queue_examples(L,initial)
    prev = fixtures.LANES/"monthly/wave27"
    hooks = fixtures.at(prev/"controller_hooks.py","_same_installed_v3_pair_hooks")
    prior_interface = L.W.checked(L.S.pin(prev/"PAIR_INTERFACE.json"))
    month = L.W.checked(plan["pair_interface"]["monthly_control"])
    assert month["month"]["scope"]==L.MONTH and month["installed"]==prior_interface["installed"]==bound["installed"]
    assert L.W.checked(month["native_empty_plan"])["native_exit"]==0
    # This local projection tests compatibility. It is never a release or a replacement monthly interface.
    pair = dict(pair=[L.TASK,L.MONTH],daily=binding["daily"],month=month["month"],
                installed=month["installed"],original_parent_source=prior_interface["original_parent_source"])
    engine = L.scope(hooks.hooks,{"MONTH":L.MONTH})(prior_interface,pair)
    test = fixtures.at(prev/"test_controller_hooks.py","_same_original_parent_fixture")
    shared = L.scope(test.unit,{"__file__":str(HERE/"verify_interface.py")})
    accepted = shared(engine,root/"parent-pass","ok")
    rejected = shared(engine,root/"parent-preparation-rejected","prep_failure")
    snapshot = L.P.current_resources(L.BOARD,bound["caps"],plan["pair_interface"])
    assert initial==L.H.raw_formal() and not L.BOARD.exists() and not L.RESULT.exists()
    assert not (HERE/"launch-owner.lock").exists()
    p=HERE/"PREDECESSOR_EVIDENCE.json"
    L.atomic_json(p,L.predecessor_facts())
    doc=dict(status="PASS_DAY59_ISOLATED_POSITIVE_NEGATIVE_AND_PAIRED_LAYOUT",scope=L.TASK,
        pair=[L.TASK,L.MONTH],daily_binding=binding_ref,predecessor=L.S.pin(p),
        installed_native=native,daily_admission=result,formal_key_dedup=selected,
        shared_parent_private_case=accepted,refused_parent_private_case=rejected,
        monthly_control=plan["pair_interface"]["monthly_control"],pair_layout=plan["pair_interface"],
        original_parent_source=prior_interface["original_parent_source"],resource_readback=snapshot,
        next_monthly_interface_published=(L.MONTHLY/"PAIR_INTERFACE.json").is_file(),
        actual_source_data_expanded=False,real_shared_lock_opened=False,production_started=False,formal_write=False)
    target=HERE/"INTERFACE_PRECHECK.json"
    L.P.write(target,doc)
    print(json.dumps(L.S.pin(target),ensure_ascii=False))


if __name__=="__main__":
    main()
