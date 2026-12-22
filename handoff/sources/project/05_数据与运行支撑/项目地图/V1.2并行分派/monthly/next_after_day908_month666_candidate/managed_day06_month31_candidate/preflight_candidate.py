"""Read-only Day06/Month31 preflight, with main-controller-only staging."""
import json
import os
import shutil
import sys

from contract import HERE, ISSUER, PAIR, REAL_LOCK, build_case, need, preview_inputs
from fiscal_gate import Pending, custody, guard
from pair_parent import observed_openers
from prepare_pair import fresh_owners, publish


def preflight_main(stage=False):
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_DAY06_MONTH31_REQUIRED")
    if stage:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE")
    else:
        sys.addaudithook(guard)
    try:
        live = custody()
        c, digest, sources, day_refs, _, month_refs, node, queue = build_case(live)
        fresh_owners()
        openers = observed_openers(REAL_LOCK)
        if openers:
            raise Pending("SHARED_PRODUCTION_INODE_NOT_IDLE")
        cap = c["resource_group"]
        disk = shutil.disk_usage(HERE).free
        need(disk >= cap["disk_reserve"] + cap["output_bytes"], "ORIGINAL_PAIR_DISK_FLOOR")
        output = {"status": "ORIGINAL_DAY06_MONTH31_CONTRACT_READY", "pair": PAIR, "contract_sha256": digest,
                  "formal_fiscal138": live["fiscal"]["final"], "cross080": live["cross_if_preceded"],
                  "owners": {"daily": c["daily"], "monthly": c["month"]}, "source_pins": sources,
                  "original_day_metadata_refs": len(day_refs), "original_month_metadata_refs": len(month_refs),
                  "disk_free_bytes": disk, "three_books": live["books"], "production_started": False,
                  "production_lock_opened": False, "signed": False, "formal_written": False}
        if stage:
            output["staged"] = publish(HERE / "PREDECESSORS.json", live)
        code = 0
    except Pending as error:
        output, code = {"status": "WAITING_NO_PRODUCTION", "reason": str(error)}, 75
    except (ValueError, KeyError, TypeError, OSError, AssertionError) as error:
        output, code = {"status": "PRESERVE_NO_PRODUCTION", "reason": str(error)}, 2
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return code
