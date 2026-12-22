"""Pinned controls for the one continuation of the existing 13-task ledger."""
from pathlib import Path
import sys

HOME=Path(__file__).resolve().parent
LEGACY=HOME.parent/"month61_autonomous_v1"
sys.path.insert(0,str(LEGACY))
from controls import CTL,MIB,PIPE,PROJ,STATE,WAVE,bound,doc,module,need,publish,read,sha,wire

PARENT=PIPE/"runtime_multifamily_v2"
ORACLE=LEGACY/"verification_14_2010_v1"
ORACLE_HOME=ORACLE/"bucket_14"
ADOPTION_PATH=CTL/"MONTH61自动流水线_首批六项接续采用_v1.json"
SCOPE="month61.14.2010"
STAGE="calculation_correctness_only"
PARENT_SHA="6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"
ROOT_ACCEPT_SHA="7e68b00de8928374eb5cca0f58586ec8252307f43e5d18891d85b3f16e240045"
REAL_PROOF_SHA="cce9b5433187a9f214e9adf3eca1c79c71f7a88a5bc59ead5895625f58d87343"
SCHEDULING_SHA="523d0fd37cefb49d99f513e7177961155bc070c93a0fdb8bb1e610ca6c7b85a9"
UPSTREAM_SHA="8cd95cfdcaee977a6e1fa3819b346639439daf695aef7853b9c52925e0a31847"
PROOF_STATUS="OWNED_EXACT_B101_BUCKET14_2010_CALCULATION_CHECK_ONLY"
CANDIDATE_STATUS="MONTH61_FIRST_BATCH_19_TASKS_NOT_ACTIVATED"


def sources():
    parent,parent_pin=doc(PARENT/"binding.json",PARENT_SHA)
    root_accept,root_pin=doc(PIPE/"controller_checks/month61_adapter_root_acceptance.json",ROOT_ACCEPT_SHA)
    proof,proof_pin=doc(ORACLE/"delivery_manifest.json",REAL_PROOF_SHA)
    need(root_accept["status"]=="PASS_CODE_REGISTRY_AND_ARTIFICIAL_RECOVERY_NOT_REAL_MONTH61_PRODUCTION" and
         root_accept["manifest"]["sha256"]=="2f5c2bdf063c8cd851a031c02ca3dab780e32305567901087b9438075266115b" and
         proof["status"]=="REAL_ORACLE_AND_FIVE_ARCHIVE_CHECKS_NATIVE_COMPLETE" and
         proof["stage"]==STAGE and proof["efficacy"] is proof["live_registration"] is False,
         "ROOT_CODE_AND_REAL_INDEPENDENT_PROOF")
    return parent,parent_pin,root_pin,proof,proof_pin


def load_core(parent):
    upstream=module("upstream",PARENT/"upstream.py",UPSTREAM_SHA)
    priority=module("_month61_v2_dispatch",PARENT/"scheduling.py",SCHEDULING_SHA)
    tools=upstream.bundle_tools()
    def continuation_order(plan):
        old={k:v for k,v in plan.items() if not k.startswith("month61.")}
        additions={k:v for k,v in plan.items() if k.startswith("month61.")}
        need(len(old)==13 and len(additions) in (0,6),"EXACT_PRIOR_AND_NEXT_STAGE_SIZES")
        return priority.order(old)|additions
    return priority.enable(tools.load_core(parent["upstream"]),order_func=continuation_order),priority
