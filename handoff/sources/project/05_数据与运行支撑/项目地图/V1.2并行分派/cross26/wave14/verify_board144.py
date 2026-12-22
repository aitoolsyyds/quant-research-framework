"""Exercise the live managed handoff and reject actual obsolete receipts without production effects."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import board144 as board
import handoff144 as handoff


def read_only(event, args):
    if event == "open":
        path, _, flags = args
        if isinstance(path, (str, bytes)):
            assert Path(os.fsdecode(path)).resolve() != board.prior.LOCK, "AUDIT_PRODUCTION_LOCK_OPEN"
        if flags is not None:
            assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND), "AUDIT_WRITE_OPEN"
    if event == "subprocess.Popen":
        argv = args[1]
        assert (Path(argv[0]).name in {"lsof", "ps"}
                or list(argv) == [sys.executable, "-B", str(handoff.TECH / "run.py"), "preflight"]), argv
    assert event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink", "fcntl.flock"}, event


def command(*args):
    with patch.object(sys, "argv", [str(board.ENTRY), *args]), redirect_stdout(StringIO()) as output:
        code = board.main()
    return {"code": code, "stdout": json.loads(output.getvalue())}


def rejected(action, expected):
    try:
        action()
    except board.prior.NotReady as error:
        assert str(error) == expected, str(error)
        return str(error)
    raise AssertionError("EXPECTED_REJECTION_DID_NOT_OCCUR")


def main():
    sys.addaudithook(read_only)
    old_formal_path = handoff.FISCAL.with_name("wave19") / "adoption_candidate/FORMAL_ACCEPTANCE.json"
    old_formal_ref = board.pin(old_formal_path)
    old_fiscal = board.doc(old_formal_ref)
    stale_fiscal = {"scope": old_fiscal["scope"], "periods": old_fiscal["scope"].split(".")[1:],
                    "keys": old_fiscal["keys_this_pair"], "fixed_samples": old_fiscal["samples_this_pair"],
                    "official_periods": old_fiscal["official_months"], "official_keys": old_fiscal["official_keys"]}
    old_tech = handoff.TECH.with_name("wave18_next_coverage")
    old_refs = [board.pin(old_tech / f"2010_03_{native}/independent_arithmetic/SUMMARY.json")
                for native in (195267, 195523)]
    old_supplement = [board.doc(ref) for ref in old_refs]
    old_native = [board.doc(board.pin(old_tech / f"2010_03_{row['native']}/READBACK.json"))["record"]
                  for row in old_supplement]
    stale_results = {"fiscal114": rejected(lambda: handoff.fiscal_shape(stale_fiscal),
                                           "FISCAL116_EXACT_SCOPE_OR_COVERAGE_REQUIRED"),
                     "technical18": rejected(lambda: handoff.technology_ids(old_native, old_supplement),
                                               "TECH_WAVE19_EXACT_TWO_ORIGINAL_AND_SUPPLEMENTAL_IDENTITIES_REQUIRED")}
    seal = board.doc(board.pin(board.frozen.RECEIPT))["checks"]
    queue = board.doc(seal["original_queue"])
    actual_prefix = board.validate_prefix(queue, board.prefix())
    assert len(actual_prefix) == 9
    live = command("preflight")
    assert live["code"] in (0, 75), live
    if not board.SLOT.exists():
        unsigned = command("run")
        assert unsigned == {"code": 75, "stdout": {"status": "PENDING_NO_COMPUTE",
                                                    "reason": "EXACT_WAVE14_COORDINATOR_SLOT_REQUIRED"}}, unsigned
    else:
        unsigned = {"status": "SKIPPED_BECAUSE_COORDINATOR_SLOT_EXISTS"}
    print(json.dumps({"status": "MANAGED_WAVE14_ADAPTER_READ_ONLY_VERIFIED", "at": board.prior.now(),
                      "adapter": board.pin(board.ENTRY), "handoff": board.pin(Path(handoff.__file__)),
                      "frozen_preflight": board.pin(board.frozen.RECEIPT), "retained_segments": len(actual_prefix),
                      "obsolete_receipts": [old_formal_ref, *old_refs], "stale_rejections": stale_results,
                      "current_preflight": live, "unsigned_run": unsigned,
                      "production_lock_opened": False, "production_started": False, "formal_writes": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    assert __debug__
    main()
