"""Reconcile the daily queue and run the original exact plans for its first unpaid scope."""
import importlib.util
import inspect
import json
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W15 = HERE.with_name("wave15")
PRIOR_SOURCE = W15 / "preflight_next.py"
spec = importlib.util.spec_from_file_location("_released_wave15_daily_preflight", PRIOR_SOURCE)
prior = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prior)
S,W,H,D,R = prior.S,prior.W,prior.H,prior.D,prior.R
old,retarget = prior.old,prior.retarget
assert S.pin(PRIOR_SOURCE)["sha256"]=="018a1a98eec2163ba95ca1052f6e9eb5acb6c7157d32c66b0e917780705abb8b"


def bind(fn, environment, replacement=None):
    values = fn.__globals__ | environment
    if replacement is None:
        clone = FunctionType(fn.__code__,values,fn.__name__,fn.__defaults__,fn.__closure__)
        clone.__kwdefaults__=fn.__kwdefaults__
        return clone
    text = inspect.getsource(fn)
    old,new = replacement
    assert text.count(old)==1
    exec(compile(text.replace(old,new),str(PRIOR_SOURCE)+":exact_successor", "exec"),values)
    return values[fn.__name__]


def write(path, value):
    return bind(prior.write,{"HERE":HERE})(path,value)


select_scope = bind(prior.select_scope,{"W14":W15},
    ('"acceptance56/MODERATOR_FORMAL_ACCEPTANCE.json"','"moderator_candidate/MODERATOR_FORMAL_ACCEPTANCE.json"'))
empty_owner = bind(prior.empty_owner,{"HERE":HERE})
verify_inputs = bind(prior.frozen_contract,{"HERE":HERE})
native_plan = bind(prior.orig_plan,{"HERE":HERE,"W14":W15,"write":write})
pair_interface = bind(prior.pair_interface,{},("int(match[1]) > 25","int(match[1]) > 26"))


def resource_observation(owner,caps,monthly):
    probe = S.load("_exact_daily58_resource_probe",S.PIPE/"scheduler_v2/processes.py")
    shared = R.LOCK.stat()
    readback = R.process_snapshot()
    holders = list(map(int,readback["openers"]))
    cross = S.PARALLEL/"cross26/wave9/LOCK_ACQUIRED.json"
    cross_identity = W.checked(S.pin(cross))
    assert cross_identity["lock"]==str(R.LOCK) if "lock" in cross_identity else cross_identity["inode"]==shared.st_ino
    assert (cross_identity["device"],cross_identity["inode"])==(shared.st_dev,shared.st_ino)
    avail = probe.memory_available()
    disk = shutil.disk_usage(owner.parent).free
    month_refs = None
    work = None
    if monthly.get("monthly_control"):
        control = W.checked(monthly["monthly_control"])
        resources = control["resource"]["work_resource"]
        month_refs = dict(monthly_control=monthly["monthly_control"], scope=monthly["monthly"]["scope"],
                          owner_disk_free_bytes=shutil.disk_usage(Path(monthly["monthly"]["owner"]).parent).free)
        work = dict(rss_bytes=caps["rss_bytes"]+resources["rss_bytes"],threads=caps["threads"]+resources["threads"],
                    output_bytes=caps["output_bytes"]+resources["output_bytes"],reserve_bytes=caps["min_free_disk_bytes"])
        work["live_host_budget_pass"]=(avail>=work["rss_bytes"] and min(disk,month_refs["owner_disk_free_bytes"])>=
                                      work["output_bytes"]+work["reserve_bytes"])
    return dict(at=R.now(),available_memory_bytes=avail,daily_owner_disk_free_bytes=disk,daily_caps=caps,
                daily_host_budget_pass=avail>=caps["rss_bytes"] and disk>=caps["output_bytes"]+caps["min_free_disk_bytes"],
                shared_inode=dict(path=str(R.LOCK),device=shared.st_dev,inode=shared.st_ino),open_descriptor_pids=holders,
                cross26_acquisition=S.pin(cross),cross26_scope=cross_identity["task"],
                cross26_acquisition_pid=cross_identity["pid"],cross26_acquisition_pid_seen=cross_identity["pid"] in holders,
                monthly=month_refs,paired_concurrent_budget=work,production_lock_opened=False)


def main():
    snapshot = H.raw_formal()
    record,order = select_scope(snapshot)
    task = record["task"]
    f = S.FROZEN/task/"execution_v1"
    owner = S.BOARD/f'V1.2全量验收/daily6_wave16_{record["bucket"]:02d}_{record["year"]}_run_001'
    root = Path(mkdtemp(prefix="preflight-",dir=HERE))
    inventory = empty_owner(record,f,owner)
    frozen,inputs = verify_inputs(record,f)
    plan = native_plan(frozen,f,owner,inputs,root)
    pair = pair_interface(frozen,owner,plan)
    capacity = resource_observation(owner,frozen["caps"],pair)
    after = H.raw_formal()
    assert select_scope(after)[1]==order and not owner.exists()
    target = root/"PREFLIGHT.json"
    write(target,dict(status="PASS_EXACT_NEXT_DAILY6_READ_ONLY_NATIVE_PLAN",at=R.now(),official_order=order,
        official_byte_snapshot_unchanged=snapshot==after,ownership=inventory,frozen=frozen,original_plan=plan,
        pair_interface=pair,live_capacity=capacity,production_started=False,production_lock_opened=False,formal_written=False))
    print(json.dumps(S.pin(target),ensure_ascii=False))


if __name__=="__main__":
    main()
