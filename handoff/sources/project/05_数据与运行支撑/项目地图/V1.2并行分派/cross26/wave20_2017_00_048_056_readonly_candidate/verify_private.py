"""Exercise exact native inheritance and failure handling using only private short workers."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import ModuleType
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M

G = M.P
PRIOR = HERE.with_name("wave19_2017_00_032_040_after_month29_candidate") / "verify_private.py"
PIN = "a295815657a8602d8664bc62c76646215ed453852e7ed8f6946642f62f297b6d"


def reused_fixtures():
    raw = PRIOR.read_bytes()
    assert sha256(raw).hexdigest() == PIN
    text = raw.decode().replace("[32, 40]", "[48, 56]").replace('sample_keys"]) == 13', 'sample_keys"]) == 15')
    text = text.replace(r'queue["jobs"][:2]', r'queue["jobs"][:3]')
    text = text.replace(r'job["id"] in {"000_008","016_024"}', r'job["id"] in {"000_008","016_024","032_040"}')
    text = text.replace("month29_priority_predecessors", "wave29_priority_predecessors")
    text = text.replace("ORIGINAL_WAVE28_MONTH29_AND_BOTH_CROSS_RELEASES_VERIFIED", G.FISCAL_READY)
    text = text.replace("WAIT_FOR_REAL_WAVE28_MONTH29_AND_RELEASE", "WAIT_FOR_REAL_WAVE29_FORMAL134_AND_RELEASE")
    namespace = ModuleType("_cross20_private_regression")
    namespace.__file__ = str(__file__)
    exec(compile(text, str(PRIOR), "exec"), vars(namespace))
    return namespace


def private_fiscal_checks(root, frozen, inode, prior):
    progress = deepcopy(G.exact(frozen["formal_books"]["progress"]))
    axis = progress["FISCAL162_formal_axis_current"]
    axis["accepted_periods"] += ["202101", "202102"]
    axis["accepted_keys"] = G.FISCAL_COUNTS[1]
    fixture_adopt = root / "private-adopt"
    fixture_adopt.mkdir()
    board = root / "private-board"
    with patch.multiple(G, ADOPT=fixture_adopt, BOARD=board, FORMAL=fixture_adopt / "FINAL_READBACK.json"):
        pending = G.fiscal_terminal(progress, [], {}, {}, inode, prior)
        assert pending["status"] == G.PENDING and pending["current_fiscal_counts"] == list(G.FISCAL_COUNTS)
        old_final = G.FISCAL.with_name("wave28_next_frozen_candidate") / "adoption_candidate/FINAL_READBACK.json"
        G.FORMAL.write_bytes(old_final.read_bytes())
        try:
            G.fiscal_terminal(progress, [], {}, {}, inode, prior)
        except ValueError as error:
            assert "UNEXPECTED_ACTUAL_RECEIPT_OWNER" in str(error), error
            rejection = str(error)
        else:
            raise AssertionError("PRIVATE_OLD_WAVE28_RECEIPT_ENTERED_WAVE29")
    return {"counts_only_cannot_unlock": pending["status"], "copy_of_old_real_Wave28_final_rejected": rejection}


def main():
    rehearsals = reused_fixtures()
    fixture = rehearsals.original_fixtures()
    root = Path(mkdtemp(prefix="private-native-048-056-", dir=HERE)).resolve()
    fixture.fence(root)
    hardware_only = G.frozen_report()
    prior = G.prior_segments(hardware_only, G.O.same_inode())
    actual = G.exact(G.pin(HERE / "ACTUAL_GOVERNED_GATE.json"))
    native = fixture.fixture(root, M.original_reader())
    stage = rehearsals.verify_stage(fixture, actual, root)
    fiscal = private_fiscal_checks(root, hardware_only, G.O.same_inode(), prior["third_segment"])
    assert native["actual_private_original_driver_failed_A"]["exit"] == 17
    assert native["original_B_builder_not_called_and_no_B_spawn"] is True
    assert [x["exit"] for x in native["actual_private_sequence_A_B"]] == [0, 0]
    return {"status": "PASS_PRIVATE_048_056_ORIGINAL_SUPERVISOR_AND_LIVE_WAIT", "scope": M.SCOPE,
            "segment": M.SEGMENT, "native": native, "custody": stage, "private_fiscal": fiscal,
            "production_lock_opened": False, "production_started": False, "issued": False, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
