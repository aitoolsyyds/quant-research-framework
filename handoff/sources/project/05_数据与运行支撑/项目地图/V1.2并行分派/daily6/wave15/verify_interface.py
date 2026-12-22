"""Exercise the real V3 integration and native scheduler with private fixtures."""
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
MONTH = LANES / "monthly/wave26"
sys.dont_write_bytecode = True


def at(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    part = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(part)
    return part


def monthly(L, bound):
    ref = L.S.pin(MONTH / "PAIR_INTERFACE.json")
    interface = L.W.checked(ref)
    m = interface["monthly"]
    control = L.W.checked(interface["month_control"])
    assert control["month"] == m and m["scope"] == L.MONTH
    assert interface["installed"] == control["installed"] == bound["installed"]
    assert interface["shared_lock"] == bound["shared_lock_path"] == str(L.R.LOCK)
    assert tuple(interface["callbacks"]["daily_prepare_before_month"]) == L.PHASES
    assert bound["peer_monthly_control"] == interface["month_control"]
    assert not interface["production_started"] and not interface["shared_lock_opened"]
    assert not any(Path(path).exists() for path in (m["state"], m["output"], bound["native_state"], bound["output"]))
    day, month = Path(bound["board"]), Path(m["owner"])
    assert day.resolve() == day and month.resolve() == month
    assert not (day.is_relative_to(month) or month.is_relative_to(day))
    assert len({m["private_lock"], bound["private_scheduler_lock"], str(L.R.LOCK)}) == 3
    year = L.W.checked(m["year_readset"])
    month_refs = {ref["path"]: ref for ref in year["prepared_payloads"] + year["public_references"] + year["B_payloads"]}
    shared = [ref for ref in bound["input_refs"] if ref["path"] in month_refs]
    assert all(ref == month_refs[ref["path"]] for ref in shared)
    assert {r["path"] for r in bound["cache"]}.isdisjoint(r["path"] for r in year["prepared_payloads"])
    resource, cap = interface["resource"]["work_resource"], bound["caps"]
    return dict(monthly_interface=ref, monthly_scope=m["scope"], monthly_owner=m["owner"], monthly_output=m["output"],
        monthly_state=m["state"], monthly_private_lock=m["private_lock"], daily_owner=bound["board"],
        daily_output=bound["output"], daily_state=bound["native_state"], daily_private_lock=bound["private_scheduler_lock"],
        shared_readonly_refs=shared, prepared_market_paths_overlap=0, paired_rss_bytes=resource["rss_bytes"]+cap["rss_bytes"],
        paired_threads=resource["threads"]+cap["threads"], paired_output_bytes=resource["output_bytes"]+cap["output_bytes"],
        reserve_before_outputs=cap["min_free_disk_bytes"])


def refusals(L, root):
    argv = [L.R.PYTHON, "-I", "-B", "-u", str(HERE / "launch57.py"), "run-inherited"]
    help_result = subprocess.run(argv+["--help"],capture_output=True,text=True,timeout=25,check=True)
    assert all(flag in help_result.stdout for flag in ("--slot","--slot-sha256","--production-lease-fd"))
    absent, bad = root/"ABSENT_CONTROLLER_SLOT.json", root/"UNSIGNED_FIXTURE.json"
    L.P.write(bad,{"issuer_chat":"ISOLATED_FIXTURE","purpose":"Explicitly unauthorized test"})
    tests = (("missing",absent,"0"*64,absent.name),("wrong_hash",bad,"0"*64,"CONTROLLER_ORDER_REQUIRED"),
             ("wrong_issuer",bad,L.S.pin(bad)["sha256"],"CONTROLLER_ORDER_REQUIRED"))
    out = {}
    for name,path,digest,message in tests:
        child = subprocess.run(argv+["--slot",str(path),"--slot-sha256",digest,"--production-lease-fd","99"],
                               capture_output=True,text=True,timeout=25)
        assert child.returncode==1 and not child.stdout and message in child.stderr
        ref = json.loads(child.stderr.splitlines()[0])
        refusal = L.W.checked(ref)
        assert refusal["slot"]==str(path) and refusal["scheduler_started_receipt"] is None
        assert not refusal["native_result_present"] and not refusal["formal_written"]
        log = root/f"{name}.stderr"
        log.write_text(child.stderr)
        out[name] = dict(argv=child.args,native_exit=child.returncode,refusal=ref,stderr=L.S.pin(log))
    def deny(action,message):
        try:
            action()
        except ValueError as error:
            assert message in str(error)
            return str(error)
        raise AssertionError(message)
    out["missing_predecessor"] = deny(lambda:L.checked_predecessors({"predecessors":[]}),"PAIRED_PREDECESSOR_REQUIRED")
    # These dictionaries exercise equality only. They have no real issuer, time, path or descriptor.
    child = dict(issuer_chat="ISOLATED_FIXTURE",controller_pid=1,controller_identity=[1,"fixture"],
        shared_lock={"path":str(root/"fixture")},predecessors=[],start_at="fixture",end_at="fixture",
        queue_clearance={"fixture":True})
    joint = child | {"pair":[L.TASK,L.MONTH]}
    L.bind_joint(child,joint)
    out["wrong_joint_month"] = deny(lambda:L.bind_joint(child,joint | {"pair":[L.TASK,"fixture.wrong"]}),
                                  "EXACT_DAILY57_MONTH43_V3_JOINT_WINDOW")
    return dict(help=dict(exit=help_result.returncode,argv=help_result.args,stdout=help_result.stdout),refusals=out)


def native_fixtures(L,bound,root):
    old_fd = at(HERE.with_name("wave14")/"verify_interface.py","_verified_private_fd")
    d = root/"fd-checks"
    d.mkdir()
    fd = old_fd.private_fd(L,bound["installed"],d)
    upstream = HERE.with_name("wave10")
    sys.path.insert(0,str(upstream))
    try:
        fixture = at(upstream/"rehearse_native.py","_original_native_lifecycle_fixtures")
    finally:
        sys.path.remove(str(upstream))
    fixture.L = SimpleNamespace(D=L.D,W=L.W,board_runner=L.board_runner,recorded_scheduler=L.CORE.recorded_scheduler,
        replay_scheduler_exit=L.CORE.replay_scheduler_exit,claim_owner=L.claim_owner,atomic_json=L.atomic_json)
    fixture.TASK = "synthetic-daily-57-2023"
    return dict(descriptor=fd, success=fixture.native_boundary(root/"native-ok","success",bound),
        compute_failure=fixture.native_boundary(root/"native-fail","native_failure",bound),
        owner_recovery=fixture.fixture_owner_and_uncertain(root))


def fixture_child(folder, role, fd, failing):
    root = Path(folder)
    assert root.resolve()==root and root.parent.name.startswith("v3-fixture-") and root.parent.parent==HERE
    lock = root/"local.lock"
    original, passed = lock.stat(), os.fstat(fd)
    assert (original.st_dev,original.st_ino)==(passed.st_dev,passed.st_ino)
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if role=="daily" and failing=="yes":
        return 19
    phase = {"pid":os.getpid(),"fd":fd,"device":passed.st_dev,"inode":passed.st_ino,
             "at":time.strftime("%Y-%m-%dT%H:%M:%S",time.gmtime())+f".{time.time_ns()%10**9:09d}+00:00"}
    (root/f"{role}.fd.json").write_text(json.dumps(phase))
    time.sleep(.65 if role=="daily" else .2)
    return 0


def pair_fixtures(L, binding, interface, root):
    hooks = at(MONTH/"controller_hooks.py","_month43_real_hooks")
    m = L.W.checked(interface)
    engine = hooks.hooks(m,dict(pair=[L.TASK,L.MONTH],daily=binding["daily"],month=m["monthly"],
        installed=m["installed"],original_parent_source=m["original_parent_source"]))
    prior = at(MONTH/"test_controller_hooks.py","_real_parent_synthetic_tests")
    # Keep real parent lifecycle logic. Only direct this fixture's child program and clock to our directory.
    test = L.scope(prior.unit,{"__file__":__file__})
    complete = test(engine,root/"parent-ok","ok")
    failed = test(engine,root/"parent-refused","prep_failure")
    return dict(original_parent=L.S.pin(MONTH/"controller_hooks.py"),both=complete,prep_failure=failed)


def main():
    assert sys.flags.isolated and str(HERE) not in sys.path
    loader = LANES/"monthly/wave24/queue_gate.py"
    gate = at(loader,"_verified_v3_parent_day_loader")
    L = gate.daily_module(gate.pin(HERE/"launch57.py"))
    ref = L.S.pin(HERE/"PAIR_DAILY_BINDING.json")
    binding = L.W.checked(ref)
    bound = L.prospective_binding()
    assert bound==L.W.checked(binding["daily"]["staging"]) and not binding["controller_slot_supplied"]
    assert binding["daily"]["launcher"]==L.S.pin(HERE/"launch57.py")
    baseline = L.H.raw_formal()
    predecessor = L.predecessor_facts()
    runner = L.board_runner()
    assert (runner.RUN,runner.OUTPUT,runner.PREP,runner.TASK,runner.KEYS,runner.SAMPLES)==(
        L.BOARD,L.OUT,L.FROZEN,L.TASK,L.KEYS,L.SAMPLES)
    root = Path(mkdtemp(prefix="v3-fixture-",dir=HERE))
    rejects = refusals(L,root)
    resources = monthly(L,bound)
    native = native_fixtures(L,bound,root)
    parent = pair_fixtures(L,binding,resources["monthly_interface"],root)
    assert baseline==L.H.raw_formal() and not L.BOARD.exists() and not L.RESULT.exists()
    assert not (HERE/"launch-owner.lock").exists()
    p = HERE/"PREDECESSOR_EVIDENCE.json"
    L.atomic_json(p,predecessor)
    review = dict(status="PASS_EXACT_DAILY57_V3_ADMISSION_AND_PRIVATE_REGRESSION",at=L.R.now(),scope=L.TASK,
        pair_daily_binding=ref,predecessor=L.S.pin(p),monthly_compatibility=resources,original_parent_loader=L.S.pin(loader),
        installed_plan=bound["installed_native_plan"],readonly_entry=rejects,original_scheduler_fixtures=native,
        original_parent_fixtures=parent,controller_slot_issued=False,production_started=False,
        formal_write=False,real_shared_lock_opened=False)
    draft = root/"DAILY_REVIEW_FOR_PAIR_BINDING.json"
    L.P.write(draft,review)
    binder = at(MONTH/"pair_candidate.py","_actual_month43_pair_binder")
    paired = binder.paired_contract(resources["monthly_interface"],ref,L.S.pin(draft))
    assert paired["pair"]==[L.TASK,L.MONTH] and paired["daily"]==binding["daily"]
    stamped = root/"MONTH43_PAIR_BINDER_READBACK.json"
    L.P.write(stamped,paired)
    review["actual_month43_pair_binder_readback"]=L.S.pin(stamped)
    target = HERE/"INTERFACE_VERIFICATION.json"
    L.P.write(target,review)
    print(json.dumps(L.S.pin(target),ensure_ascii=False))


if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="child":
        raise SystemExit(fixture_child(sys.argv[2],sys.argv[3],int(sys.argv[4]),sys.argv[5]))
    main()
