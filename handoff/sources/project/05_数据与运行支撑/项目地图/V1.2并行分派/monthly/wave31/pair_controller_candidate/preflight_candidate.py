"""Validate the actual pair in place and return 75 while Cross26 is pending."""
import json
from pathlib import Path
import subprocess
import sys

import fiscal_gate
from contract import contract
from handoff import HERE, Pending, fresh_owners, need, no_shared_access
from pair_parent import runtime


def preflight_main():
    no_shared_access()
    output = {"production_lock_opened": False, "production_started": False, "formal_write": False}
    try:
        validation = subprocess.run([sys.executable, "-B", str(HERE / "prepare_pair.py"), "verify"],
                                    capture_output=True, text=True, timeout=55, check=False)
        need(validation.returncode == 0, "PRIVATE_QUEUE_RECHECK_FAILED " + validation.stderr.strip())
        sealed = json.loads(validation.stdout)
        case = contract()
        isolated, sha, _, daily, _, monthly, _, queue = case
        need(isolated["pair"] == sealed["pair"] and queue["fiscal116"] == sealed["fiscal"]["formal"],
             "EXACT_INSTALLED_PAIR_INPUTS")
        for key in ("daily", "month"):
            need(isolated[key]["owner"] == sealed[{"daily": "daily_owner", "month": "monthly_owner"}[key]],
                 "EXACT_ISOLATED_OWNER_" + key)
        _, identities, available = runtime(isolated["installed"])
        need(available() >= isolated["resource_group"]["rss"], "PAIR_RESOURCE_BUDGET")
        formal = sealed["fiscal"]["formal"]
        native_fiscal = fiscal_gate.validate_fiscal(case, formal, identities, ())
        current = {Path(native_fiscal[key]["path"]).name: native_fiscal[key] for key in ("events", "progress", "index")}
        need(queue["formal_three_books"] == current, "CURRENT_FISCAL116_BOOKS_DISAGREE_WITH_SEALED_QUEUE")
        fresh_owners()
        output |= {"pair": isolated["pair"], "contract_sha256": sha, "fiscal": native_fiscal,
                   "checked_input_pins": [len(daily), len(monthly)], "private_queue": sealed["queue_scan"],
                   "preserved_old_queue": sealed["original_queue_scan"],
                   "daily_keys": 67032, "daily_samples": 72, "monthly_keys": 23973, "monthly_samples": 1464}
        cross = fiscal_gate.cross_gate(isolated["shared_lock"], formal)
        output |= {"status": "READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE", "cross26_handoff": cross}
        exit_code = 0
    except Pending as reason:
        output |= {"status": "PENDING_NO_COMPUTE", "reason": str(reason)}
        exit_code = 75
    except (ValueError, RuntimeError, OSError, KeyError, TypeError, AssertionError, subprocess.SubprocessError) as reason:
        output |= {"status": "REFUSED_NO_COMPUTE", "reason": str(reason)}
        exit_code = 2
    print(json.dumps(output, ensure_ascii=False))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(preflight_main())
