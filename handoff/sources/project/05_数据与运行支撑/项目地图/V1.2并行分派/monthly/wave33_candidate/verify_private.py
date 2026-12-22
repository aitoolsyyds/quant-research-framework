"""Check the exact plan paths and exercise the pair control using private children."""

import ast
import contextlib
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import WAVE32
import contract as frozen_contract
from contract import HERE, MONTHLY, pin, read
import controller
import fiscal_gate as fiscal
from fiscal_gate import Pending
from prepare_pair import PREVIEW, validate_plans
from review import recover_candidates, replay
from release import release_once


name = WAVE32 / "verify_private.py"
raw = name.read_bytes()
assert sha256(raw).hexdigest() == "2afc84582c609e3a1b9b500452a50b85efaebc6d951d80d292bddc869c0009c0"
source = raw.decode()
for old, new in (
    ('WAVE32_PARENT_FAILED', 'WAVE33_PARENT_FAILED'),
    ('["preview"]', '["preflight"]'),
    ('"technical_launcher"', '"cross16_launcher"'),
    ('65790', '59502'), ('27084', '24400'),
    ('"technical_handoff"', '"cross26_handoff"'), ('"technical_closed_at"', '"cross_closed_at"'),
    ('formal = write(fiscal / "FORMAL_ACCEPTANCE.json"', 'formal = write(fiscal / "adoption_candidate/FORMAL_ACCEPTANCE.json"'),
):
    assert old in source
    source = source.replace(old, new)
wanted = {"write", "refused", "private_pair", "private_recovery", "private_contract", "private_slot_window"}
functions = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in wanted]
assert len(functions) == len(wanted)
exec(compile(ast.Module(body=functions, type_ignores=[]), str(name), "exec"), globals())


def private_gates(base):
    root = base / "fiscal"
    board = root / "controller_launch"
    missing = root / "adoption_candidate/FINAL_READBACK.json"
    child = subprocess.run([sys.executable, "-I", "-B", "-c", "raise SystemExit(7)"], check=False)
    with patch.multiple(fiscal, FINAL=missing, FBOARD=board):
        wait = refused(fiscal.custody, "WAITING_FOR_WAVE24_ACTUAL_FORMAL124_FINAL_READBACK", Pending)
        write(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": child.returncode})
        failed = refused(fiscal.custody, "WAVE24_ORIGINAL_NATIVE_PARENT_FAILED_PRESERVE")
        for invalid in (False, "0"):
            write(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": invalid})
            refused(fiscal.custody, "WAVE24_ORIGINAL_NATIVE_PARENT_FAILED_PRESERVE")
    assert fiscal.load_fiscal_proof().__name__ == "fiscal_formal"
    with patch.object(fiscal, "custody", return_value=({"official": {"future": "true"},
                    "same_inode": {"inode": 15}}, {"closed_at": "fixture-only"})):
        stale = refused(lambda: fiscal.cross_gate({"inode": 15}, {"old": "Wave23"}), "WAVE33_REQUIRES_EXACT_FISCAL124")
    return {"real_failed_child_exit": child.returncode, "missing": wait, "failure": failed, "old": stale}


def private_release(base):
    base.mkdir()
    lock = base / "fixture.lock"
    lock.touch()
    identity = lock.stat()
    custody = {"lock": str(lock), "device": identity.st_dev, "inode": identity.st_ino}
    wait = write(base / "WAIT.json", {"at": datetime.now(timezone.utc).isoformat()})
    result = write(base / "RESULT.json", {"fixture": True})
    out = release_once(base, wait, result, custody, lock=lock, budget=1)
    assert out == release_once(base, wait, result, custody, lock=lock, budget=1)
    write(base / "RESULT.json", {"fixture": "drift"})
    refused(lambda: release_once(base, wait, result, custody, lock=lock, budget=1), "ORIGINAL_RECEIPT_PIN_MISMATCH")
    return {"private_same_inode_closed": True, "repeat_read_only": True, "result_drift_rejected": True}


def check_real_frozen_plans():
    preview = read(PREVIEW)
    lock = preview["observed_current_prerequisites"]["shared_inode"]
    validate_plans(preview, {"same_inode": lock})
    return {"approved_cache_scope_pins_verified": True, "same_single_shared_calendar": True}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="wave33-private-", dir=HERE) as directory:
        base = Path(directory)
        result = {"status": "PASS_ISOLATED_WAVE33_CANDIDATE", "actual_frozen_plans": check_real_frozen_plans(),
                  "formal_predecessor_refusal": private_gates(base / "gates"),
                  "day_failure_stops_month": private_pair(base / "day-failure", "daily"),
                  "month_failure_retains_day": private_pair(base / "month-failure", "month"),
                  "both_using_one_private_descriptor": private_pair(base / "pair", None),
                  "physical_publication_recovery": private_recovery(base / "physical"),
                  "paired_native_plan_contract": private_contract(base / "contract"),
                  "private_signed_slot_gate": private_slot_window(), "private_release": private_release(base / "release"),
                  "production_started": False, "production_lock_opened": False, "formal_write": False}
    print(json.dumps(result, ensure_ascii=False, indent=2))
