"""Bind Daily57's real receipts to the proven Daily56 acceptance and copy transaction."""
import argparse
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import launch57 as native

S,W,R,H = native.S,native.W,native.R,native.H
TASK, BOARD, KEYS, SAMPLES = native.TASK,native.BOARD,native.KEYS,native.SAMPLES
L, ROUTE = H.L,"OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
COORD = S.PARALLEL/"monthly/wave26/controller_runs/moderator_after_fiscal201808_09"
CANDIDATE = HERE/"CANDIDATE_57_2023.json"
REVIEW = HERE/"COPY_RECOVERY.json"
SOURCE56 = HERE.parents[1]/"wave14/acceptance56/verify56.py"
FORMAL56 = SOURCE56.with_name("MODERATOR_FORMAL_ACCEPTANCE.json")
assert S.pin(SOURCE56)["sha256"]=="26b723a61cf2588c7d452089961fbd7ef9969f7f9cf9b6e17af2522dec7761aa"
spec = importlib.util.spec_from_file_location("_previous_verified_day56_transaction",SOURCE56)
old = importlib.util.module_from_spec(spec)
spec.loader.exec_module(old)
adapt = old.adapted
publish = adapt(old.prior.publish,{"HERE":HERE})


def formal_position():
    axis = json.loads(H.raw_formal()["raw"][L.PROGRESS])["FISCAL162_formal_axis_current"]
    assert len(axis["accepted_periods"])==106 and {"201808","201809"}<=set(axis["accepted_periods"])
    assert axis["accepted_keys"]==40761630
    return native.formal_position()


def read_control():
    result_ref = S.pin(native.RESULT)
    result = W.checked(result_ref)
    assert result["scope_id"]==TASK and result["status"]=="PASS" and result["formal_writes"]==0
    assert not result["clickup_written"] and not result["old_paths_written"]
    admission = W.checked(result["admission"])
    slot_ref = S.pin(COORD/"DAILY_SLOT.json")
    assert admission["slot"]==slot_ref
    slot = W.checked(slot_ref)
    joint = W.checked(slot["joint_control_source"])
    assert slot["joint_control_source"]==S.pin(COORD/"JOINT_SLOT.json")
    assert slot["scope"]==TASK and slot["staging"]==S.pin(native.MATERIAL) and slot["board"]==str(BOARD)
    native.bind_joint(slot,joint)
    request = W.checked(joint["request"])
    assert joint["request"]==S.pin(COORD/"REQUEST.json") and joint["issuer_chat"]==native.D.COORDINATOR
    assert request["pid"]==joint["controller_pid"] and request["identity"]==joint["controller_identity"]
    assert request["contract"]==joint["contract"] and request["release"]==joint["release"]
    assert slot["predecessors"]==admission["predecessors"]
    assert {p["scope"] for p in slot["predecessors"]}=={native.PRIOR,"fiscal162.201808.201809"}
    launch_lock = slot["shared_lock"]
    pair_ref = S.pin(COORD/"RESULT.json")
    pair = W.checked(pair_ref)
    parent_ref = S.pin(COORD/"WAIT.json")
    parent = W.checked(parent_ref)
    assert parent["source"]=="ACTUAL_PARENT_WAIT" and parent["native_exit"]==0 and parent["controller_result"]==pair_ref
    assert pair["status"]=="PASS_PAIR" and pair["production"] and not pair["formal_write"] and not pair["problems"]
    assert pair["shared_fd_closed"] and not pair["explicit_unlock"]
    drain = pair["drain"]
    assert drain["all_other_openers_gone"] and not drain["other_openers"] and not drain["remaining_identities"]
    acquire = W.checked(pair["acquisition"])
    assert pair["acquisition"]==S.pin(COORD/"LOCK_ACQUIRED.json")
    assert acquire["pid"]==parent["pid"]==request["pid"]
    assert acquire["lock"]==str(R.LOCK)==launch_lock["path"]
    lock = R.LOCK.stat()
    assert (acquire["device"],acquire["inode"])==(lock.st_dev,lock.st_ino)==(launch_lock["device"],launch_lock["inode"])
    assert (acquire["fd"],acquire["device"],acquire["inode"])==(admission["fd"],admission["device"],admission["inode"])
    assert not native.D.previous_observer.exact_pid(parent["pid"],request["identity"])
    wait_ref = S.pin(COORD/"daily.exit.json")
    wait = W.checked(wait_ref)
    started = W.checked(wait["launch"])
    assert wait==pair["waits"]["daily"] and wait["launch"]==S.pin(COORD/"daily.launch.json")
    assert wait["source"]=="OWN_SUBPROCESS_WAIT" and wait["native_exit"]==0 and wait["interruption"] is None
    assert wait["pid"]==started["pid"]==admission["pid"] and started["parent"]==parent["pid"]
    assert started["process_identity"]==admission["identity"] and started["inherited_fd"]==acquire["fd"]
    assert not native.D.previous_observer.exact_pid(wait["pid"],admission["identity"])
    assert W.checked(wait["stdout"])==result_ref==pair["business"]["daily"]["result"]
    assert pair["business"]["daily"]["receipt"]==result["receipt"]
    assert pair["business"]["daily"]["coverage"]==dict(numeric=result["independent_comparison"],structure=result["structure"])
    S.match(wait["stderr"])
    when = datetime.fromisoformat
    assert when(acquire["at"])<when(wait["at"])<=when(drain["at"])<=when(parent["at"])
    prep_ref = S.pin(COORD/"DAILY_PREPARED.json")
    prepared = W.checked(prep_ref)
    assert prepared==pair["daily_plan"] and prepared["task"]==TASK and prepared["parent_pid"]==wait["pid"]
    assert (prepared["config"],prepared["policy"])==(result["config"],result["policy"])
    assert set(prepared["native_preparation"])==set(native.PHASES)
    for item in prepared["native_preparation"].values():
        S.verify_pins(item.values())
        terminal = W.checked(item["exit"])
        assert terminal["native_wait"] and terminal["native_exit"]==0 and terminal["reason"] is None
        assert terminal["launch"]==item["launch"] and terminal["log"]==item["log"]
    scheduler = W.checked(result["scheduler_exit"])
    launch = W.checked(scheduler["launch"])
    S.match(scheduler["log"])
    assert scheduler["native_exit"]==0 and scheduler["native_wait"] and scheduler["reason"] is None
    assert scheduler["pid"]==launch["pid"] and launch["parent_pid"]==wait["pid"] and launch["shared_lease_fd"]==acquire["fd"]
    exits = []
    for phase in ("compute","check"):
        item = result["native"][phase]
        terminal = W.checked(item["exit"])
        S.match(item["worker_log"])
        assert terminal["phase"]==phase and terminal["native_exit"]==terminal["supervisor_exit"]==0
        assert terminal["reason"] is None and terminal["mode"]=="fresh" and not terminal["reconciled_orphan"]
        assert terminal["proofs"]==item["proofs"]
        assert all(W.checked(ref)["claim_token"]==terminal["claim_token"] for ref in terminal["proofs"].values())
        exits.append(item["exit"])
    assert exits==pair["business"]["daily"]["exits"]
    state = W.checked(result["calculation_status"])
    assert (state["counts"]["passed"],state["counts"]["total"],state["active_tasks"],state["issues"])==(1,1,[],[])
    details = dict(result=pair_ref,parent_wait=parent_ref,lock_receipt=pair["acquisition"],joint_slot=slot["joint_control_source"],
        daily_slot=slot_ref,controller_pid=parent["pid"],controller_identity=joint["controller_identity"],
        device=acquire["device"],inode=acquire["inode"],fd=acquire["fd"],closed=True,daily_wait=wait_ref,
        daily_end=wait["at"],drain_end=drain["at"],parent_wait_at=parent["at"],other_lane_output_opened=False)
    return result_ref,result,prep_ref,prepared["identity"],exits,details


def input_plan():
    proof = W.checked(S.pin(native.PREVIEW))
    fields = proof["frozen"]
    ready,project = (S.read(native.FROZEN/name) for name in ("READY.json","PROJECTION_SCOPE.json"))
    plan,samples = (W.checked(ready[name]) for name in ("first_bucket_plan","sample_plan"))
    bound = W.checked(S.pin(native.MATERIAL))
    refs = fields["frozen_controls"]
    assert fields["input_refs"]==bound["input_refs"] and fields["cache"]==plan["parts"]
    assert bound["exact_inputs"]==refs and ready["sample_plan"]==bound["frozen_sample_plan"]
    assert fields["keys"]==KEYS and fields["samples"]==SAMPLES and fields["frame_count"]==1288
    assert lanecache_matches(plan,fields)
    return None,ready,plan,samples,project,refs,{ref["path"]:ref for ref in fields["input_refs"]}


def lanecache_matches(plan,field):
    return plan["existing_cache_reused"] and plan["projected_raw_archive_bytes"]==0 and len(field["input_refs"])==30


qualification = adapt(old.prior.qualification_axis,{},(
    ("ids % 64 == 55","ids % 64 == 57"),("== 11906","== 12640"),("342 * 250","337 * 250"),
))
products = adapt(old.prior.verify_products,dict(native=native,P=SimpleNamespace(input_plan=input_plan,FORMAL=FORMAL56),
    TASK=TASK,KEYS=KEYS,SAMPLES=SAMPLES,BOARD=BOARD,qualification_axis=qualification),
    (('(55, "2023")','(57, "2023")'),('== 51 and','== 57 and')))


def collect():
    formal = formal_position()
    result_ref,result,prepared,identity,exits,pair = read_control()
    summary,samples,inputs = products(result,identity,exits)
    product = publish(HERE/"INDEPENDENT_PRODUCT_READBACK.json",dict(task=TASK,result=result_ref,
        structure=summary,comparisons=samples,snapshots=inputs,all_keys_independent_arithmetic=False,
        actual_vendor_timestamps_known=False,effects=False))
    candidate = publish(CANDIDATE,dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION",
        provenance_route=ROUTE,task_id=TASK,keys=KEYS,samples=SAMPLES,calculate_only=True,effects=False,
        all_keys_independent_arithmetic=False,efficacy_authorized=False,identity=identity,
        canonical_key_sha256=summary["digest"],states=summary["states"],columns=summary["columns"],
        result=result_ref,outer_wait=pair["daily_wait"],pair=pair["result"],native_exits=exits,
        B_receipt=result["receipt"],manifest=result["ready"],partitions=result["partitions"],
        frozen=S.pin(S.FROZEN/"ALL_SCOPE_READY.json"),scheduler_exit=result["scheduler_exit"],prepared=prepared,
        pair_terminal=pair,independent_product_readback=product,prior_formal_event=formal["previous_event"],
        frozen_queue=formal["queue"],fiscal_baseline=dict(periods=106,keys=40761630)))
    return candidate,pair,{"stat_only_same_inode":True,"production_lock_acquired":False,"other_lane_outputs_opened":False}


BOUND = dict(HERE=HERE,TASK=TASK,KEYS=KEYS,SAMPLES=SAMPLES,CANDIDATE=CANDIDATE,REVIEW=REVIEW,
             native=native,publish=publish,collect=collect,__file__=__file__,formal_position=formal_position)
transaction = adapt(old.transaction,BOUND)
delta = adapt(old.delta,BOUND)
rejections = adapt(old.verify_rejections,BOUND)
replay_runtime = BOUND | dict(transaction=transaction,delta=delta,verify_rejections=rejections)
interrupt = adapt(old.child_interrupt,replay_runtime)
rehearse = adapt(old.rehearse,replay_runtime)
raw_formal_gate = adapt(old.formal_gate,replay_runtime,(
    ('PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY','PASS_DAILY57_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY'),
))


def formal_gate(candidate_sha,review_sha):
    ref,body,change,commit = raw_formal_gate(candidate_sha,review_sha)
    pair = body["pair_terminal"]
    parent = W.checked(pair["parent_wait"])
    assert parent["native_exit"]==0 and parent["source"]=="ACTUAL_PARENT_WAIT" and parent["controller_result"]==body["pair"]
    assert parent["pid"]==pair["controller_pid"] and pair["closed"] and not pair["other_lane_output_opened"]
    return ref,body,change,commit


formal_command = adapt(old.check_or_post,replay_runtime | dict(formal_gate=formal_gate),(
    ('P.official_position()["formal_55"]','formal_position()["previous_event"]'),
    ('PASS_DAILY_56_2023_FORMAL','PASS_DAILY_57_2023_FORMAL'),
))
rehearse = adapt(old.rehearse,replay_runtime,(
    ('PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY','PASS_DAILY57_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY'),
))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode",required=True)
    modes.add_parser("rehearse")
    child = modes.add_parser("interrupt-copy")
    child.add_argument("folder")
    child.add_argument("digest")
    child.add_argument("point",choices=("events","progress"))
    for mode in ("formal-check","apply-official"):
        cli = modes.add_parser(mode)
        cli.add_argument("--candidate-sha256",required=True)
        cli.add_argument("--review-sha256",required=True)
    args = parser.parse_args()
    if args.mode=="rehearse":
        rehearse()
    elif args.mode=="interrupt-copy":
        interrupt(args.folder,args.digest,args.point)
    else:
        print(json.dumps(formal_command(args.candidate_sha256,args.review_sha256,write=args.mode=="apply-official"),
                         ensure_ascii=False))


if __name__=="__main__":
    main()
