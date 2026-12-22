"""Bind the observed isolated exit and verified output to a controller candidate."""
import json

import recheck
from recheck import audit

W = recheck.WORK
SCOPE = recheck.SCOPE


def records():
    binding = audit.read(recheck.BINDING)
    receipt = audit.read(recheck.RESULT)
    launch_path, exit_path = [W / name for name in ("CHECK_LAUNCH.json", "CHECK_EXIT.json")]
    launch, end = audit.read(launch_path), audit.read(exit_path)
    captured, old, _, node, _, payload, now, _, _ = recheck.controls()
    recheck.assert_same_live(binding["initial_live"], now)
    recheck.assert_same_live(binding["initial_live"], audit.read(W / "FINAL_STATE.json"))
    assert end["native_exit"] == end["supervisor_exit"] == 0 and end["reason"] is None
    assert end["source"] == "OWN_SUBPROCESS_WAIT_AND_PINNED_ADAPTER_COMPLETION"
    assert end["sqlite_written"] is False and end["phase"] == "check"
    assert set(end["proofs"]) == {"worker_launched", "adapter_launched", "worker_completed"}
    p = {k: audit.read(audit.checked(ref)) for k, ref in end["proofs"].items()}
    keys = ("claim_token", "argv_sha256", "pid", "pgid", "start_identity")
    for key in keys:
        assert len({p[name][key] for name in p}) == 1
    worker, adapter, completed = (p[n] for n in ("worker_launched", "adapter_launched", "worker_completed"))
    assert worker["pid"] == worker["pgid"] == launch["worker_pid"] == end["supervisor_pid"]
    assert worker["start_identity"] == launch["worker_start_identity"][1] == end["supervisor_start_identity"]
    assert worker["argv_sha256"] == end["argv_sha256"] == launch["argv_sha256"] == recheck.digest(launch["argv"])
    assert worker["claim_token"] == launch["claim_token"] == end["claim_token"]
    assert adapter["adapter_start_identity"] == end["adapter_start_identity"]
    assert completed["native_exit"] == 0
    assert adapter["adapter_pid"] == end["adapter_pid"] == completed["adapter_pid"] == receipt["pid"]
    assert receipt["binding"] == audit.pin(recheck.BINDING)
    assert receipt["status"] == "PASS_ISOLATED_READONLY_D115_RECHECK"
    assert receipt["original_stored_compute_exit"] == old["native_producer"]["exit"]
    assert receipt["formal_posted"] is False
    assert receipt["prior_check_exit"] is None and receipt["prepared_objects_read"] == 0
    assert receipt["production_calculations"] == 0 and receipt["checked_unique_parquet"] == 896
    assert binding["limits"]["rss_bytes"] >= end["sampled_group_rss_peak_bytes"]
    assert binding["limits"]["rss_bytes"] >= receipt["peak_rss_bytes"]
    old_paths = [old["producer_ready"], old["producer_result"], old["producer_attempt"]]
    all_refs = [*old_paths, *old["commit_pins"], *payload.values()]
    for ref in all_refs:
        audit.checked(ref)
    assert len(payload) == 896 and len(old["commit_pins"]) == 128
    assert tuple(receipt["months"]) == recheck.MONTHS
    for month, result in receipt["months"].items():
        assert result["keys"] == old["months"][month]["keys"] == 377298
        assert result["independent_cases"] == 2916 and result["difference_count"] == 0
        assert result["states"] == old["months"][month]["state_counts"]
        assert result["strictPIT"] is result["all_keys_independent_arithmetic"] is False

    recovery = dict(
        schema_version=1, kind="standalone_original_native_compute_with_isolated_native_check",
        source_task_state_at_readback="checking", original_sqlite_result_identity=None,
        original_calculation=old["native_producer"], old_original_check_exit=None,
        old_original_check_exit_observed=False,
        independent_check=audit.pin(recheck.RESULT),
        native_check={"launch": audit.pin(launch_path), "exit": audit.pin(exit_path),
                      "proofs": end["proofs"], "adapter_pid": end["adapter_pid"]},
        input_binding=audit.pin(recheck.BINDING), expected=binding["expected"],
        comparator=receipt["comparator"], producer_ready=old["producer_ready"],
        producer_result=old["producer_result"], producer_attempt=old["producer_attempt"],
        commit_pins=old["commit_pins"], payload_pins=list(payload.values()),
        all_keys_independent_arithmetic=False, effects=False,
    )
    recovery["independent_recovery_identity"] = recheck.digest(recovery)
    candidate = dict(
        task_id=SCOPE, identity=node["identity"], sqlite_result_identity=None,
        result_origin="STANDALONE_MIXED_RECOVERY", months=old["months"],
        structure_keys=754596, prespecified_numeric_cases=5832, all_keys_independent_arithmetic=False,
        recovery=recovery, effects=False)
    audit.save(W / "CANDIDATE_RECORD.json", candidate)
    verification = dict(
        task=SCOPE, at=audit.now(), checks=receipt["months"], original_producer=old["native_producer"],
        new_independent_check=recovery["native_check"], candidate=audit.pin(W / "CANDIDATE_RECORD.json"),
        all_128_commit_896_payload_pins_rehashed_after_wait=True,
        original_check_exit_unknown=True, historical_old_state_unchanged=True,
        price_lock_was_not_opened_by_this_lane=True, launched_06_07=False,
        published=False, actual_formal_months=now["formal_months"], actual_formal_keys=now["formal_keys"],
        live_readback=now,
    )
    audit.save(W / "VERIFICATION.json", verification)
    print(json.dumps({"status": "PASS", "keys": 754596, "samples": 5832,
                      "native_exit": end["native_exit"], "candidate": verification["candidate"]}))


if __name__ == "__main__":
    assert __debug__
    records()
