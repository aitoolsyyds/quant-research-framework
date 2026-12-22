"""Compile exact ten-to-fourteen-to-twenty queue controls, retaining the native failure."""
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
ROOT=PIPE.parents[1]
sys.path.insert(0,str(PIPE/"month61_autonomous_v1"))
from controls import CTL,MIB,STATE,doc,read,module,need,publish

ARCHIVE_DIR=PIPE/"finite_fiscal_commit_adoption_v1"
ARCHIVE_ROOT=ARCHIVE_DIR/"detached_once"
OLD_REVIEW=PIPE/"controller_checks/fiscal_archive_queue_root_adoption.json"
OLD_REVIEW_SHA="83aaa3575fcac2b8bf89f77b2ad2ffd657a0f821ec427d86a0585bbd96617ba7"
ARCHIVE_MAN="61e460a10264cc9d1e87529abaef89df8dbec67c8aaaf09553de866697392a1e"
ARCHIVE_QUEUE_SHA="ad4b5643d5e09d45d5c849957461f149e582d27e0e72b34a09b2e11e7afd4b72"
R9=PIPE/"finite_fiscal_recovery_v1"
R9_CODE="d97fdfa9edfc8c0754abe5c0d11af6221a1160022faa9132aeeabbab0faec710"
MF=PIPE/"runtime_multifamily_v2"
MF_SHA="6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"
S19=PIPE/"month61_first_batch_adoption_v2"
S19_SHA="48a229e9bf355b8338b04fdc0686005e43ab57415d5e85329f8c8278303bf266"
S19_CODE="b58aed44529fdbc7548f07c47578c07a024a048d00d5baedb7696378d6bd45f5"
ADOPT=CTL/"MONTH61自动流水线_首批六项接续采用_v1.json"
ADOPT_SHA="21c367060c4964d584f6c3ca76f0f36a2c6209cd8f5a16ff429b7723866ceecc"
FAILED="fiscal162.201202.201203"
ARCHIVE="fiscal162_archive.201202.201203"
TARGET="fiscal162cp.201210.201211"
REASON="ORIGINAL_NATIVE_EXIT_1_COMMIT_ARCHIVE_CHECK_SEPARATE"
PYTHON=ROOT/".venv-qlib/bin/python"
STAGE="calculation_correctness_only"


def pins():
    receipt,rp=doc(OLD_REVIEW,OLD_REVIEW_SHA)
    source,sp=doc(ARCHIVE_DIR/"delivery_manifest.json",ARCHIVE_MAN)
    need(receipt["manifest_sha256"]==sp["sha256"] and receipt["original_task"]==FAILED and receipt["task"]==ARCHIVE and
         receipt["original_native_exit"]==1 and receipt["same_sqlite"] is receipt["old9_identities_unchanged"] is True and
         receipt["effects"] is False and source["efficacy"] is False,"FROZEN_ARCHIVE_ROOT_ADOPTION")
    for p in source["files"]:
        if p["path"].endswith((".py",".json",".md")):
            need(read(Path(p["path"]))[0]==p,"ARCHIVE_CODE_CONTROL_DRIFT")
    return receipt,rp,source,sp


def read_pair(cfg,registry):
    return tuple(doc(Path(p["path"]),p)[0] for p in (cfg,registry))


def archive_modules():
    sys.path.insert(0,str(ARCHIVE_DIR))
    try:
        recovery=module("recovery",R9/"recovery.py",R9_CODE)
        arch=module("_successor_archive_queue",ARCHIVE_DIR/"recovery_queue.py",ARCHIVE_QUEUE_SHA)
    finally:
        sys.path.remove(str(ARCHIVE_DIR))
    return recovery,arch


def stage_module():
    return module("_archive_successor_stage20",S19/"stage.py",S19_CODE)


def prepare(*,write=False):
    _,rp,_,ap=pins()
    recovery,archive_queue=archive_modules()
    old,old_limits,prior,prior_versions,prior_controls=archive_queue.bound_config()
    stage=stage_module()
    first,_,_,first_proof,_,_=stage.previous.checked_bundle(stage.V1_SHA)
    parent,pp=doc(MF/"binding.json",MF_SHA)
    s19,s19p=doc(S19/"binding.json",S19_SHA)
    adoption,adp=doc(ADOPT,ADOPT_SHA)
    need(stage.STATE==STATE and s19["parent"]==first["parent"]==pp and
         first["future_adoption"]==adp and first["config"]==s19["config"] and first["registry"]==s19["registry"] and
         adoption["effects"] is False and len(adoption["annual"])==1 and len(adoption["archives"])==5 and
         len(prior)==10,"ADOPTED_ORIGINAL_SCOPE_AND_MONTH61_SLOTS")
    c10,r10=read_pair(*prior_controls)
    ac,=[x for x in c10["tasks"] if x["id"]==ARCHIVE]
    archive_entries=[e for e in r10["entries"] if e["argv_prefix"][3]==str(ARCHIVE_DIR/"adopt.py")]
    need(len(archive_entries)==2 and {e["role"] for e in archive_entries}=={"compute","check"} and
         ac["check_resource_class"]=="comparison","EXACT_ARCHIVE_ARCHETYPE")
    core=old["core"]
    written={}
    expected=dict(prior)
    for slot,basis in ((14,parent),(20,s19)):
        cfg,policy=read_pair(basis["config"],basis["registry"])
        original_cfg=dict(cfg)
        original_rows=core.load_plan(Path(basis["config"]["path"]),Path(basis["registry"]["path"]),verify_inputs=False)[2]
        need(len(original_rows)==slot-1 and "fiscal_archive_metadata" not in cfg["resource_limits"]["classes"] and
             str(ARCHIVE_DIR) not in policy["output_roots"],"ORIGINAL_STAGE_DOES_NOT_ALREADY_ADOPT_ARCHIVE")
        cfg["tasks"]=[*original_cfg["tasks"],ac]
        cfg["resource_limits"]["classes"]["fiscal_archive_metadata"]=c10["resource_limits"]["classes"]["fiscal_archive_metadata"]
        policy["output_roots"].append(str(ARCHIVE_DIR))
        policy["entries"].extend(archive_entries)
        p=HERE/f"config_{slot}.json"
        r=HERE/f"registry_{slot}.json"
        if write:
            need(not p.exists() and not r.exists(),"NEW_PROVENANCE_CONTROLS_ONLY")
            publish(p,cfg)
            publish(r,policy)
        actual,c=doc(p)
        pol,reg=doc(r)
        need(actual==cfg and pol==policy,"EXACT_REPRODUCIBLE_ARCHIVE_ONLY_MERGE")
        root,limits,rows,versions=core.load_plan(p,r,verify_inputs=False)
        need(root==STATE and len(rows)==slot and rows[ARCHIVE]==prior[ARCHIVE] and
             all(rows[k]==v for k,v in original_rows.items()) and
             all(rows[k]==v for k,v in expected.items()) and
             (limits["production_slots"],limits["comparison_slots"],limits["memory_budget_bytes"],
              limits["min_free_disk_bytes"])==(2,1,9<<30,8<<30),"EXACT_UNCHANGED_TASK_IDENTITIES_AND_CAPS")
        expected=rows
        written[slot]=dict(config=c,registry=reg,rows=rows,versions=versions,limits=limits)
    diff=set(written[20]["rows"])-set(written[14]["rows"])
    need(diff==set(first_proof["added"]) and all(k.startswith("month61.") for k in diff) and
         set(written[14]["rows"])-set(prior)==set(first_proof["unchanged"])-set(old["plan"]),
         "EXACT_ORIGINAL_FOUR_PLUS_SIX")
    return dict(old=old,prior=prior,prior_versions=prior_versions,prior_controls=prior_controls,
                stages=written,recovery=recovery,archive_queue=archive_queue,stage=stage,
                original_parent=parent,original_parent_pin=pp,old_review=rp,archive_manifest=ap,
                s19=first,s19pin=s19p,adoption=adp,month61_new=sorted(diff))


def summary(ctx):
    return dict(status="ARCHIVE_SUCCESSOR_CONTROL_PLAN_NOT_DISPATCHED",stage=STAGE,
         historical_failure=FAILED,archive_task=ARCHIVE,original_adapter_exit=1,rows_by_epoch=[10,14,20],
         successful_scopes_by_epoch=[9,13,19],formal_definitions=527,planned_units=1928,
         old_review=ctx["old_review"],archive_manifest=ctx["archive_manifest"],month61_adoption=ctx["adoption"],
         unchanged_active_rows=len(ctx["prior"]),added_month61=ctx["month61_new"],
         stages={str(s):{k:v for k,v in p.items() if k!="rows"}|{"task_identities":{k:w["identity"] for k,w in p["rows"].items()}}
                 for s,p in ctx["stages"].items()},live_state_reads=0,real_launches=0,effects=False)
