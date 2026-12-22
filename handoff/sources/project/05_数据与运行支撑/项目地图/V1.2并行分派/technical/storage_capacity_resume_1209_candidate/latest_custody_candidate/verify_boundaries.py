"""Private fixture tests for preflight wiring and the exact Wave30 append scope."""

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import sys
from tempfile import mkdtemp


HERE = Path(__file__).resolve().parent


def load_preview():
    spec = spec_from_file_location("storage_custody_preview", HERE / "preview.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def wire(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()


def test():
    p = load_preview()
    c = p.load("contract")
    prior = p.load("predecessor")
    entry = p.load("storage_original_controller")
    chain = p.load("storage_original_day_chain")
    readback = json.loads((HERE / "ACTUAL_PREFLIGHT_V6.json").read_bytes())
    proof = readback["verified_134"]
    inode = proof["wave29_original"]["same_inode"]
    fixture = Path(mkdtemp(prefix="boundaries-", dir=HERE))
    adopt = fixture / "adoption"
    board = fixture / "board"
    adopt.mkdir()
    board.mkdir()
    release_path = board / "SAME_INODE_RELEASE.json"
    release_path.write_bytes(wire(inode | {"inode": inode["inode"] + 1, "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                                            "acquired": True, "closed": True}))
    terminal_path = board / "NATIVE_TERMINAL_READBACK.json"
    terminal_path.write_bytes(wire({"fixture_only": True}))
    formal_path = adopt / "FORMAL_ACCEPTANCE.json"
    formal_path.write_bytes(wire({"fixture_only": True}))
    wrong_label = fixture / "wrong-scope"
    wrong_label.mkdir()
    (wrong_label / "FINAL_READBACK.json").write_bytes(wire({"status": "WAVE30_FISCAL136_READBACK",
                                                           "scope": "fiscal162.202105.202106"}))
    no_release = fixture / "missing-release"
    no_release.mkdir()
    terminal_shape = {"status": "WAVE30_FISCAL136_READBACK", "scope": p.OWNER, "fixture_only": True}
    (no_release / "FINAL_READBACK.json").write_bytes(wire(terminal_shape))
    (adopt / "FINAL_READBACK.json").write_bytes(wire(terminal_shape | {"native_readback": chain.pin(terminal_path),
                                                                     "same_inode_release": chain.pin(release_path)}))
    first_adopt, first_board = p.ADOPT, p.BOARD
    baseline = {name: (HERE / "official_134_snapshot" / name).read_bytes() for name in chain.NAMES}
    verification = {"fixture_only": True, "sha256": "fixture_verification"}
    event = {"event": "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1", "task_id": p.OWNER, "periods": list(p.PERIODS),
             "added_keys": 910116, "accepted_keys": 52692606, "prespecified_numeric_cases": 5832,
             "standalone_recovery": {"verification": verification}, "at": "2026-12-09T05:08:09.008745+00:00"}
    formal_ref = {"fixture_only": True}
    future = {"formal_event": event, "formal_receipt": formal_ref}
    index, progress = json.loads(baseline[chain.INDEX]), json.loads(baseline[chain.PROGRESS])
    index["updated_at"] = progress["at"] = event["at"]
    index["pairs"][p.OWNER] = {"task_id": p.OWNER, "structure_keys": 910116, "prespecified_numeric_cases": 5832,
                              "months": {month: {"keys": keys, "prespecified_numeric_cases": 2916}
                                         for month, keys in p.PERIODS.items()}, "recovery": event["standalone_recovery"]}
    axis = progress[chain.FISCAL]
    axis["accepted_periods"] += list(p.PERIODS)
    axis["accepted_keys"] = 52692606
    axis["percent"] = axis["accepted_keys"] / axis["planned_keys"] * 100
    axis["scope"] = axis["scope"].replace("134 complete months", "136 complete months")
    extension = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    live = {chain.INDEX: wire(index), chain.EVENTS: baseline[chain.EVENTS] + extension, chain.PROGRESS: wire(progress)}
    sys.addaudithook(p.safe_io)
    receipts = []

    def reject(name, fn, expected_type, expected_reason):
        try:
            fn()
        except expected_type as error:
            p.need(expected_reason in str(error), f"{name} returned {error}")
            receipts.append({"case": name, "observed_reason": str(error), "actual_case": "isolated"})
            return
        raise AssertionError("Unexpected acceptance: " + name)

    try:
        p.ADOPT = fixture / "absent-final"
        reject("missing_original_formal_terminal",
               lambda: p.future_chain(chain, c.Pending, {}, {}, {}, {}, inode),
               c.Pending, "WAIT_WAVE30_ORIGINAL_RECEIPT:FINAL_READBACK.json")
        p.ADOPT = wrong_label
        reject("future_scope_label_forgery",
               lambda: p.future_chain(chain, c.Pending, {}, {}, {}, {}, inode),
               ValueError, "WRONG_WAVE30_TERMINAL_SCOPE_OR_STATUS")
        p.ADOPT, p.BOARD = no_release, fixture / "absent-board"
        reject("correct_scope_without_named_original_release",
               lambda: p.future_chain(chain, c.Pending, {}, {}, {}, {}, inode),
               c.Pending, "WAIT_WAVE30_ORIGINAL_RECEIPT:SAME_INODE_RELEASE.json")
        p.ADOPT, p.BOARD = adopt, board
        reject("forged_different_inode_release",
               lambda: p.future_chain(chain, c.Pending, {}, {}, {}, {}, inode),
               ValueError, "WAVE30_CHAIN_EXACT_RECORDED_SAME_INODE_REQUIRED")
    finally:
        p.ADOPT, p.BOARD = first_adopt, first_board

    p.validate_books(chain, live, baseline, future, formal_ref, verification)
    receipts.append({"case": "exact_book_append_logic", "actual_case": "isolated", "passed": True})
    reject("duplicated_fiscal_append",
           lambda: p.validate_books(chain, live | {chain.EVENTS: live[chain.EVENTS] + extension},
                                    baseline, future, formal_ref, verification),
           ValueError, "EXACT_ONE_WAVE30_EVENT_APPEND_REQUIRED")
    reject("progress_clock_not_bound_to_original_append",
           lambda: p.validate_books(chain,
                                    live | {chain.PROGRESS: wire(progress | {"at": "2026-12-09T05:08:10+00:00"})},
                                    baseline, future, formal_ref, verification),
           ValueError, "WAVE30_PROGRESS_CLOCK_MISMATCH")
    reject("fiscal_index_clock_not_bound_to_original_append",
           lambda: p.validate_books(chain,
                                    live | {chain.INDEX: wire(index | {"updated_at": "2026-12-09T05:08:10+00:00"})},
                                    baseline, future, formal_ref, verification),
           ValueError, "WAVE30_FISCAL_INDEX_CLOCK_MISMATCH")
    reordered = progress | {chain.FISCAL: axis | {"accepted_periods": sorted(axis["accepted_periods"])}}
    reject("historical_fiscal_periods_reordered",
           lambda: p.validate_books(chain, live | {chain.PROGRESS: wire(reordered)},
                                    baseline, future, formal_ref, verification),
           ValueError, "EXACT_WAVE30_FISCAL_PROGRESS_APPEND_REQUIRED")
    progress["OTHER39_daily6_formal_axis_current"]["accepted_keys"] += 1
    reject("changed_other_progress_axis",
           lambda: p.validate_books(chain, live | {chain.PROGRESS: wire(progress)},
                                    baseline, future, formal_ref, verification),
           ValueError, "UNRELATED_PROGRESS_AXIS_CHANGE")
    entry.AUTH = fixture / "no_A_grant.json"
    original_resources = entry.phase_resources
    try:
        # The authorization test models an available host. Live previews retain the resource check.
        entry.phase_resources = lambda: None
        reject("original_authorization_protection_after_predecessor_returns",
               lambda: p.invoke_original(entry, prior, lambda: proof["wave29_original"]),
               c.Pending, "WAIT_EXACT_SEPARATE_ORIGINAL_A_D74_ROLE_APPROVAL")
        receipts[-1]["isolated_host_capacity"] = "available"
    finally:
        entry.phase_resources = original_resources
    print(json.dumps({"status": "ALL_PRIVATE_BOUNDARIES_OBSERVED", "fixture_root": str(fixture),
                      "cases": receipts, "signed": False, "production_started": False,
                      "production_lock_opened": False, "D74_body_opens": 0, "formal_credit": 0},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    test()
