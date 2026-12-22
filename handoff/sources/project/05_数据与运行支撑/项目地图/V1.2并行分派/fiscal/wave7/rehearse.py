"""Rehearse a single fiscal append using the real ledger code and private copies."""
from copy import deepcopy
from datetime import datetime
import fcntl
import json
from pathlib import Path
import tempfile
from types import FunctionType
from unittest.mock import patch

from preflight import HOME, V2, collector


class InterruptedBeforeEvents(Exception):
    pass


def reject(action, token):
    try:
        action()
    except (ValueError, AssertionError, RuntimeError) as exc:
        assert token in str(exc), str(exc)
        return str(exc)
    raise AssertionError(f"expected rejection {token}")


def snapshot(ledger, directory):
    return {n: ledger.read(directory / n) for n in ledger.NAMES}


def fingerprint(ledger, snapshot_bytes):
    return {key: ledger.sha(raw) for key, raw in snapshot_bytes.items()}


def main():
    post = collector()
    target, special, ledger = post.T, post.mixed, post.L
    context, actual = target.lc.load()
    base = context["base"]
    april, august = special.APR, special.AUG
    next_pair = "fiscal162.201706.201707"
    keys = (april, next_pair, august)
    live_ctl = target.v1.evidence.CTL
    row_before, paused_before = target.v1.evidence.snapshot(base)
    live_raw = snapshot(ledger, live_ctl)
    assert live_raw == actual["raw"]
    assert april not in actual["index"]["pairs"] and august in actual["index"]["pairs"]
    assert next_pair not in actual["index"]["pairs"]
    base_months, base_keys = len(actual["official"]), sum(actual["official"].values())
    assert (base_months, base_keys) == (90, 34694730)
    print("LIVE_READONLY_BASELINE", base_months, base_keys, flush=True)

    proof = Path(tempfile.mkdtemp(prefix="proof-", dir=HOME))
    ctl, work = proof / "ledger_copy", proof / "journal_copy"
    ctl.mkdir()
    for name, raw in live_raw.items():
        ledger.durable(ctl / name, raw)
    before = special.read_ledger(target, ctl, base)
    new = special.april_candidate(target, base)
    existing_aug = before["index"]["pairs"][august]
    stats = {}
    target.closure(new, stats)
    target.closure(existing_aug, stats)

    def verify_before_replace(_name):
        target.recheck(stats)
        rows_now, paused_now = target.v1.evidence.snapshot(base)
        assert paused_before is paused_now
        assert all(rows_now[k] == row_before[k] for k in keys), "FISCAL_SOURCE_SQLITE_ROWS_MOVED"

    changes = special.april_changes(target, base, new)
    tx = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    planned, after_bytes = changes(ctl, deepcopy(before), [new])
    post.compare(before, after_bytes, planned, [new])
    changed = deepcopy(new)
    changed["recovery"]["old_original_check_exit_observed"] = True
    conflicts = {"divergent_candidate": reject(lambda: changes(ctl, deepcopy(before), [changed]),
                                               "APR_PUBLISH_REQUIRES_EXACT_VERIFIED_RECORD")}
    existing_conflict = deepcopy(before)
    existing_conflict["index"]["pairs"][april] = changed
    conflicts["divergent_existing_index"] = reject(lambda: changes(ctl, existing_conflict, [new]),
                                                   "APR_EXISTING_EVIDENCE_CONFLICT")
    no_native_exit = new["recovery"]["native_check"]["exit"]
    original_read = special.read_ref

    def alternative_native_receipt(match_target, ref):
        payload = original_read(match_target, ref)
        if ref == no_native_exit:
            return payload | {"native_exit": 1}
        return payload

    with patch.object(special, "read_ref", side_effect=alternative_native_receipt):
        conflicts["authentic_candidate_with_failed_native_checker"] = reject(
            lambda: special.april_changes(target, base, new), "APR_CHECK_ACTUAL_WAIT_AND_REPORT_ORDER")
    assert snapshot(ledger, ctl) == live_raw and not work.exists()

    callback_order = []

    def interrupt(name):
        verify_before_replace(name)
        callback_order.append(name)
        if name == ledger.EVENTS:
            raise InterruptedBeforeEvents(name)

    with ledger.writer(work):
        assert ledger.recover(ctl, work) is None
        with (work / "export.lock").open("rb") as rival:
            try:
                fcntl.flock(rival, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise AssertionError("private writer allowed a competing lock owner")
        try:
            tx(ctl, work, before, [new], before_replace=interrupt)
        except InterruptedBeforeEvents as exc:
            assert exc.args == (ledger.EVENTS,)
        else:
            raise AssertionError("native transaction did not hit the injected interruption")
    active = work / "active.json"
    journal_bytes = active.read_bytes()
    journal_meta = json.loads(journal_bytes)
    partial = snapshot(ledger, ctl)
    assert callback_order == [ledger.INDEX, ledger.EVENTS]
    assert fingerprint(ledger, partial) == {
        name: journal_meta["after" if name == ledger.INDEX else "before"][name]
        for name in ledger.NAMES
    }
    (proof / "observed_active_journal.json").write_bytes(journal_bytes)
    print("INTERRUPTION_VERIFIED_INDEX_ONLY_AND_ORIGINAL_LOCK_EXCLUSIVE", flush=True)

    with ledger.writer(work):
        event_path = ctl / ledger.EVENTS
        foreign = partial[ledger.EVENTS] + b"{}\n"
        event_path.write_bytes(foreign)
        conflicts["journal_third_party_drift"] = reject(
            lambda: ledger.recover(ctl, work, before_replace=verify_before_replace),
            "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
        assert event_path.read_bytes() == foreign and active.read_bytes() == journal_bytes
        assert (ctl / ledger.PROGRESS).read_bytes() == partial[ledger.PROGRESS]
        event_path.write_bytes(partial[ledger.EVENTS])
        recovered = ledger.recover(ctl, work, before_replace=verify_before_replace)
        assert recovered == [april] and not active.exists() and not (work / "staging").exists()
    final_bytes = snapshot(ledger, ctl)
    assert fingerprint(ledger, final_bytes) == journal_meta["after"]
    post.compare(before, final_bytes, recovered, [new])
    final = special.read_ledger(target, ctl, base)
    events = [json.loads(line) for line in final_bytes[ledger.EVENTS][len(live_raw[ledger.EVENTS]):].splitlines()]
    assert len(events) == 1 and events[0]["task_id"] == april and events[0]["result_identity"] is None
    assert final["index"]["pairs"] == before["index"]["pairs"] | {april: new}
    assert final["index"]["pairs"][august] == existing_aug and next_pair not in final["index"]["pairs"]
    counts = len(final["official"]), sum(final["official"].values())
    assert counts == (base_months + len(new["months"]), base_keys + new["structure_keys"]) == (92, 35449326)
    print("ORIGINAL_REPLAY_ACCEPTED_PRIVATE_TOTALS", *counts, flush=True)

    orphan = target.N["verify_recovery"](base)
    prior, prior_stats, routes = post.verify_prior(context, final, orphan)
    assert prior == final["index"]["pairs"]
    assert routes[april] == special.APR_ROUTE and routes[august] == special.august.ROUTE
    target.recheck(prior_stats)
    counterfeit = deepcopy(final)
    counterfeit_raw = deepcopy(events[0])
    counterfeit_raw["standalone_recovery"]["old_original_check_exit_observed"] = True
    counterfeit["raw"][ledger.EVENTS] = (live_raw[ledger.EVENTS] +
        json.dumps(counterfeit_raw, ensure_ascii=False).encode() + b"\n")
    conflicts["counterfeit_shared_event"] = reject(
        lambda: post.verify_prior(context, counterfeit, orphan), "APR_SHARED_EVENT_PROOF_DRIFT")
    print("NATIVE_COLLECTOR_REVERIFIED_BOTH", routes[april], routes[august], flush=True)

    with ledger.writer(work):
        assert ledger.recover(ctl, work) is None
        repeated = tx(ctl, work, final, [new], before_replace=verify_before_replace)
        assert repeated == [] and snapshot(ledger, ctl) == final_bytes and not active.exists()
    verify_before_replace(None)
    live_after = snapshot(ledger, live_ctl)
    assert live_after == live_raw, "LIVE_CONTROL_BYTES_MOVED_DURING_REHEARSAL"
    report = {
        "status": "PASS",
        "at": datetime.now().astimezone().isoformat(),
        "live": {"read_only": True, "three_files_unchanged": True, "sqlite_pause_setting": paused_before,
                 "control_paths": {n: str(live_ctl / n) for n in ledger.NAMES},
                 "baseline_sha256": fingerprint(ledger, live_raw), "months": base_months, "keys": base_keys,
                 "specific_sqlite_rows_unchanged": {k: row_before[k]["state"] for k in keys}},
        "copy": {"location": str(ctl), "shared_journal_copy": str(work), "exclusive_writer_lock_checked": True,
                 "interruption_point": ledger.EVENTS, "intermediate_sha256": fingerprint(ledger, partial),
                 "final_sha256": fingerprint(ledger, final_bytes), "journal_tasks": recovered,
                 "append_events": len(events), "duplicate_additions": len(repeated), "months": counts[0],
                 "keys": counts[1], "prior_explicit_pairs_preserved": len(before["index"]["pairs"]),
                 "final_explicit_pairs": len(final["index"]["pairs"]), "august_event_prefix_unchanged": True},
        "conflict_rejections": conflicts,
        "collector": {"both_routes": {k: routes[k] for k in (april, august)}, "verification_routes": routes,
                      "pinned_prior_files": len(prior_stats), "direct_rechecked_source_files": len(stats),
                      "v2_source": target.pin(V2 / "post.py"), "patched_source": target.pin(HOME / "staged/post.py"),
                      "original_ledger": target.pin(Path(ledger.__file__)),
                      "april_identity": new["recovery"]["independent_recovery_identity"],
                      "august_identity": existing_aug["recovery"]["independent_recovery_identity"]},
        "next_pair": {"task": next_pair, "action_taken": False}
    }
    path = proof / "verification.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print("REPEAT_APPENDED_ZERO", str(path), flush=True)


if __name__ == "__main__":
    main()
