"""Original coordinator stage and read-only preflight, with no production dispatch."""
import json
import shutil
import sys

from contract import HERE, contract, need
from fiscal_gate import Pending, no_shared_access
from pair_parent import runtime
from prepare_pair import staged


def preflight_main(stage=False):
    no_shared_access()
    flags = {"production_started": False, "production_lock_opened": False, "formal_write": False, "issued": False}
    try:
        prepared = staged(write=stage)
        c, binding, *_ = contract()
        _, _, available = runtime(c["installed"])
        cap = c["resource_group"]
        need(available() >= cap["rss"] and shutil.disk_usage(HERE).free >= cap["disk_reserve"] + cap["output_bytes"],
             "WAVE27_PAIR_ORIGINAL_RESOURCE_FLOOR")
        result, code = {"status": "READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE", "pair": prepared["pair"],
                        "contract_sha256": binding, "fiscal": prepared["fiscal"]["formal"], "stage": stage}, 0
    except Pending as error:
        result, code = {"status": "PENDING_NO_COMPUTE", "reason": str(error)}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        result, code = {"status": "REFUSED_NO_COMPUTE", "reason": str(error)}, 2
    print(json.dumps(result | flags, ensure_ascii=False))
    return code
