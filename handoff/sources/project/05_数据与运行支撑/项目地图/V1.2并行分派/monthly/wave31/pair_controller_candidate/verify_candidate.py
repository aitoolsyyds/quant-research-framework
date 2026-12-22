"""Observe current gate and exercise wrong-source refusals with private inputs."""
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import handoff
from handoff import DAY, FISCAL, HERE, MONTH, no_shared_access, pin, read
from prepare_pair import frozen_order
from review import original_functions


def reject(fn, expected):
    try:
        fn()
    except ValueError as reason:
        assert expected in str(reason), str(reason)
    else:
        raise AssertionError(expected)
    return expected


def verify():
    no_shared_access()
    commands = {
        "preflight": [sys.executable, "-I", "-B", str(HERE / "controller.py"), "preflight"],
        "review": [sys.executable, "-B", str(HERE / "review.py"), "--job", "never-started-test"],
    }
    observed = {name: subprocess.run(cmd, capture_output=True, text=True, timeout=65, check=False)
                for name, cmd in commands.items()}
    native = observed["preflight"]
    detail = json.loads(native.stdout)
    assert detail["pair"] == [DAY, MONTH] and detail["production_lock_opened"] is False
    assert detail["fiscal"]["formal"] == pin(FISCAL / "adoption_candidate/FORMAL_ACCEPTANCE.json")
    assert native.returncode in (0, 75) and (native.returncode == 75) == (detail["status"] == "PENDING_NO_COMPUTE")
    assert observed["review"].returncode == 75, observed["review"].stderr
    provenance = handoff.PREVIOUS / "accepted_native_pair/FORMAL_POST.json"
    old_pair = read(provenance)["pair"]
    parent_job = Path(old_pair["path"]).parent
    waits = original_functions()["native_waits"]
    _, parent_wait, actual_result, lease = waits(
        parent_job, {"daily": "other39-daily6.61.2023", "month": "month61.31.2017"},
    )
    assert actual_result == old_pair and parent_wait["path"] == str(parent_job / "WAIT.json")
    assert lease["device"] > 0 and lease["inode"] > 0
    try:
        waits(parent_job, {"daily": DAY, "month": MONTH})
    except AssertionError:
        pass
    else:
        raise AssertionError("PRIOR_PAIR_ADMITTED_AS_CURRENT")
    original_old_cross = read(handoff.CROSS.with_name("wave13") / "NATIVE_RESULT.json")
    fresh = read(HERE / "QUEUE_SCAN.json")
    pending = [row["scope"] for row in fresh["daily"]["pending"]]
    month_order = fresh["monthly"]["unowned_in_frozen_order"]
    wrong_daily = deepcopy(fresh)
    wrong_daily["daily"]["first_unposted"] = pending[1]
    wrong_month = deepcopy(fresh)
    wrong_month["monthly"]["unowned_in_frozen_order"] = list(reversed(month_order))
    frozen_order(fresh, pending, month_order)
    rejected = [
        reject(lambda: handoff.cross_identity(original_old_cross), "OLD_OR_WRONG_CROSS_SEGMENT"),
        reject(lambda: frozen_order(wrong_daily, pending, month_order), "EXACT_LIVE_FROZEN_ORDER_OR_OWNER"),
        reject(lambda: frozen_order(wrong_month, pending, month_order), "EXACT_LIVE_FROZEN_ORDER_OR_OWNER"),
        reject(lambda: handoff.cross_gate(read(HERE / "PAIR_INPUTS.json")["fiscal"]["shared_lock"],
                                         pin(FISCAL.with_name("wave19") / "adoption_candidate/FORMAL_ACCEPTANCE.json")),
               "EXACT_FISCAL116_RECEIPT_REQUIRED_BY_CROSS"),
    ]
    with TemporaryDirectory(dir=HERE, prefix="private-duplicate-owner-") as temp:
        private = Path(temp)
        occupied = private / "claimed"
        occupied.mkdir()
        with patch.multiple(handoff, HERE=private, DAY_OWNER=occupied):
            rejected.append(reject(handoff.fresh_owners, "DUPLICATE_CURRENT_PAIR_OWNER_OR_CLAIM"))
    return {"status": "PASS_NO_COMPUTE_AND_PREDECESSOR_REFUSALS", "observed_preflight_exit": native.returncode,
            "observed_preflight": detail, "observed_review_exit": observed["review"].returncode,
            "original_wave30_positive_parent_wait": parent_wait, "original_wave30_rejected_as_wave31": True,
            "verified_refusals": rejected, "production_lock_opened": False, "production_started": False,
            "formal_write": False}


if __name__ == "__main__":
    print(json.dumps(verify(), ensure_ascii=False, indent=2))
