"""Isolated behavior checks for the successor's exact causal chain."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import sys

import controller as gate

sys.addaudithook(gate.guard)
zero = datetime(2026, 12, 8, tzinfo=timezone.utc)


def at(minute):
    return (zero + timedelta(minutes=minute)).isoformat()


lock = {"path": str(gate.stage.LOCK), "device": 100, "inode": 200}
fiscal = dict(scope=gate.stage.PRIOR, lock=lock, exits=[0, 0, 0], released=at(0), formal=at(1))
cross = dict(scope=gate.CROSS_SCOPE, lock=lock, exits=[0, 0, 0], launched=at(2), waited=at(3), released=at(4))
tech = dict(natives=gate.NATIVES, lock=lock, exits=[0, 0, 0, 0, 0], launched=at(5), waited=at(6),
            checked=at(7), released=at(8), finished=at(9))
native = [fiscal, cross, tech, lock]
gate.stage.require(gate.identity(*native) == lock, "EXACT_CORRECT_PRIVATE_CHAIN_REFUSED")
cases = [
    ("prior_fiscal", 0, "scope", "fiscal162.201908.201909", "WAVE23_WRONG_PREDECESSOR"),
    ("prior_cross", 1, "scope", "cross26.00.2016.segment.144_152", "WAVE23_WRONG_PREDECESSOR"),
    ("prior_technical_pair", 2, "natives", [196163, 196419], "WAVE23_WRONG_PREDECESSOR"),
    ("one_technical_lane", 2, "natives", [196483], "WAVE23_WRONG_PREDECESSOR"),
    ("cross_original_B_failed", 1, "exits", [0, 0, 1], "WAVE23_PARENT_A_B_OR_SUPPLEMENT_EXIT_FAILED"),
    ("technical_supplement_failed", 2, "exits", [0, 0, 0, 0, 3], "WAVE23_PARENT_A_B_OR_SUPPLEMENT_EXIT_FAILED"),
    ("bool_exit_refused", 2, "exits", [False, 0, 0, 0, 0], "WAVE23_PARENT_A_B_OR_SUPPLEMENT_EXIT_FAILED"),
    ("technical_opened_other_inode", 2, "lock", lock | {"inode": 201}, "WAVE23_SHARED_INODE_CHANGED"),
    ("live_path_replaced", 3, "inode", 201, "WAVE23_SHARED_INODE_CHANGED"),
    ("cross_before_fiscal_formal", 1, "launched", at(0), "WAVE23_PREDECESSOR_CLOCK_ORDER"),
    ("technical_before_cross_release", 2, "launched", at(3), "WAVE23_PREDECESSOR_CLOCK_ORDER"),
    ("release_before_B", 2, "released", at(6), "WAVE23_PREDECESSOR_CLOCK_ORDER"),
]
rejected = {}
for name, pos, field, value, reason in cases:
    fixture = [deepcopy(item) for item in native]
    fixture[pos][field] = value
    try:
        gate.identity(*fixture)
    except ValueError as exc:
        gate.stage.require(str(exc) == reason, "WRONG_PRIVATE_REJECTION:" + name)
        rejected[name] = str(exc)
    else:
        raise ValueError("UNSAFE_PRIVATE_SUCCESS:" + name)
print(json.dumps({"status": "PASS_WAVE23_PRIVATE_CHAIN_CHECKS", "positive": 1, "rejected": rejected,
                  "private_only": True, **gate.HALT}, indent=2))
