"""The controller preflight and resumable, no-production stage command."""

import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import contract, need
from fiscal_gate import Pending, no_shared_access
from pair_parent import runtime
from prepare_pair import staged


def preflight_main(stage=False):
    no_shared_access()
    flags = {"production_started": False, "production_lock_opened": False, "formal_write": False}
    try:
        prepared = staged(write=stage)
        c, digest, *_ = contract()
        _, _, available = runtime(c["installed"])
        need(available() >= c["resource_group"]["rss"], "WAVE32_PAIR_RESOURCE_BUDGET")
        output = dict(status="READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE", pair=prepared["pair"],
                      contract_sha256=digest, fiscal=prepared["fiscal"]["formal"], custody=prepared["custody"],
                      stage_only=stage, **flags)
        code = 0
    except Pending as error:
        output, code = dict(status="PENDING_NO_COMPUTE", reason=str(error), **flags), 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        output, code = dict(status="REFUSED_NO_COMPUTE", reason=str(error), **flags), 2
    print(json.dumps(output, ensure_ascii=False))
    return code


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["stage"], ["preflight"])
    raise SystemExit(preflight_main(stage=sys.argv[1] == "stage"))
