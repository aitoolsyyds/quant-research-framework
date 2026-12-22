"""Read the original queue and exercise its next daily task in native plan mode only."""
import importlib.util
import json
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W16 = HERE.with_name("wave16")
spec = importlib.util.spec_from_file_location("_verified_day58_preflight", W16/"preflight58.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
S,W,H,D,R = base.S,base.W,base.H,base.D,base.R
assert S.pin(W16/"preflight58.py")["sha256"]=="876b5ac95ced625d28b96530ea010e38b4561fe683efa0d5d1c38075f11302bc"
old,retarget,bind = base.old,base.retarget,base.bind
prior = base.prior


def write(path,value):
    return bind(prior.write,{"HERE":HERE})(path,value)


select_scope = bind(prior.select_scope,{"W14":W16},
    ('"acceptance56/MODERATOR_FORMAL_ACCEPTANCE.json"','"moderator_candidate/MODERATOR_FORMAL_ACCEPTANCE.json"'))
empty_owner = bind(prior.empty_owner,{"HERE":HERE})
verify_inputs = bind(prior.frozen_contract,{"HERE":HERE})
native_plan = bind(prior.orig_plan,{"HERE":HERE,"W14":W16,"write":write})
pair_interface = bind(prior.pair_interface,{},("int(match[1]) > 25","int(match[1]) > 27"))


def current_resources(owner,caps,pair):
    probe = S.load("_day59_existing_resource_probe",S.PIPE/"scheduler_v2/processes.py")
    identity = R.LOCK.stat()
    opened = R.process_snapshot()
    holders = list(map(int,opened["openers"]))
    fiscal = S.PARALLEL/"fiscal/wave17"
    parent_ref = S.pin(fiscal/"moderator_native_launch/LAUNCH.json")
    calc_ref = S.pin(fiscal/"run-001/compute.launch.json")
    parent,calc = map(W.checked,(parent_ref,calc_ref))
    assert parent["scope"]=="fiscal162.201812.201901"
    assert (calc["heavy_lock_device"],calc["heavy_lock_inode"])==(identity.st_dev,identity.st_ino)
    wait_path = fiscal/"moderator_native_launch/WAIT.json"
    native_wait = S.pin(wait_path) if wait_path.is_file() else None
    avail = probe.memory_available()
    disk = shutil.disk_usage(owner.parent).free
    total = None
    if pair.get("monthly_control"):
        m = W.checked(pair["monthly_control"])["resource"]["work_resource"]
        both = caps["output_bytes"]+m["output_bytes"]
        month_free = shutil.disk_usage(Path(pair["monthly"]["owner"]).parent).free
        total = dict(rss_bytes=caps["rss_bytes"]+m["rss_bytes"],threads=caps["threads"]+m["threads"],
            output_bytes=both,reserve_bytes=caps["min_free_disk_bytes"],monthly_parent_available_bytes=month_free,
            fits=avail>=caps["rss_bytes"]+m["rss_bytes"] and min(disk,month_free)>=caps["min_free_disk_bytes"]+both)
    return dict(at=R.now(),memory_available_bytes=avail,disk_available_bytes=disk,daily_declared=caps,
        daily_fits=avail>=caps["rss_bytes"] and disk>=caps["min_free_disk_bytes"]+caps["output_bytes"],
        combined_declared_and_observed=total,original_lock=dict(path=str(R.LOCK),device=identity.st_dev,inode=identity.st_ino),
        readonly_observed_lock_openers=holders,fiscal_scope=parent["scope"],fiscal_parent=parent_ref,fiscal_compute=calc_ref,
        fiscal_parent_pid=parent["pid"],fiscal_compute_pid=calc["pid"],
        same_inode_holder_pids=[pid for pid in (parent["pid"],calc["pid"]) if pid in holders],
        fiscal_native_wait_if_present=native_wait,production_lock_opened=False)


def main():
    before = H.raw_formal()
    record,order = select_scope(before)
    task = record["task"]
    f = S.FROZEN/task/"execution_v1"
    board = S.BOARD/f'V1.2全量验收/daily6_wave17_{record["bucket"]:02d}_{record["year"]}_run_001'
    root = Path(mkdtemp(prefix="preflight-",dir=HERE))
    ownership = empty_owner(record,f,board)
    scope,inputs = verify_inputs(record,f)
    plan = native_plan(scope,f,board,inputs,root)
    pair = pair_interface(scope,board,plan)
    cap = current_resources(board,scope["caps"],pair)
    after = H.raw_formal()
    assert not board.exists() and select_scope(after)[1]==order
    doc = dict(status="PASS_EXACT_NEXT_DAILY6_READ_ONLY_NATIVE_PLAN",at=R.now(),official_order=order,
        official_byte_snapshot_unchanged=before==after,ownership=ownership,frozen=scope,original_plan=plan,
        pair_interface=pair,live_capacity=cap,production_started=False,production_lock_opened=False,formal_written=False)
    write(root/"PREFLIGHT.json",doc)
    print(json.dumps(S.pin(root/"PREFLIGHT.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
