"""Freeze only the owned code, evidence and disabled plans."""
from pathlib import Path
from hashlib import sha256
import json

ROOT = Path(__file__).resolve().parent
V1 = ROOT.parent / "beta_autonomous_adapter_v1"


def bytes_pin(p):
    b = p.read_bytes()
    return dict(path=str(p), bytes=len(b), sha256=sha256(b).hexdigest())


def save(path, obj):
    with path.open("xb") as f:
        f.write((json.dumps(obj, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode())
    return bytes_pin(path)


def main():
    base_hash = "43077c1e7c47d11026a60b8beaf2151b4a356c6c789c02ffd580086925fc8d8e"
    v1 = bytes_pin(V1 / "delivery_manifest.json")
    assert v1["sha256"] == base_hash
    contents = json.loads((V1 / "delivery_manifest.json").read_bytes())["members"]
    values = contents.values() if isinstance(contents, dict) else contents
    assert all(bytes_pin(Path(p["path"])) == p for p in values)
    old = json.loads((V1 / "scope.json").read_bytes())
    R = old["representative"]
    assert sum(i["values"]["bytes"] for i in old["old_tail"]) == R["old_tail_join_read_bytes"]
    assert sum(old[k]["44"]["bytes"] for k in ("older_monthly","new_monthly")) == R["target_history_file_bytes"]
    assert sum(ref["ref"]["bytes"] for ref in old["market_inputs"]["2021-01"]["parts"]) == R["market_bytes_producer"]
    rep = json.loads((ROOT / "representative_dry.json").read_bytes())["tasks"]
    full = json.loads((ROOT / "full_dry.json").read_bytes())["tasks"]
    assert len(rep) == 3 and len(full) == 126 and all(r in full for r in rep)
    check = json.loads((ROOT / "artificial_attempt3.json").read_bytes())
    assert check["status"] == "PASS_ARTIFICIAL" and check["independent_targets"] == 34 and check["real_payload_reads"] == 0
    producer = R["old_tail_join_read_bytes"] + R["target_history_file_bytes"] + R["market_bytes_producer"]
    assert producer == 27272911
    formal_normal = 710861928
    assert formal_normal == 2 * (sum(x["body_bytes"] for x in old["market_inputs"].values()) +
        sum(x["bytes"] for name in ("older_monthly", "new_monthly") for x in old[name].values()) +
        R["old_tail_join_read_bytes"] + R["target_history_file_bytes"])
    precheck = save(ROOT / "REPRESENTATIVE_PREFLIGHT.json", dict(
        phase="calculation_correctness_only", actual_body_opened=False, real_enabled=False,
        scope=bytes_pin(V1 / "scope.json"), original_source_reads=0, initial_extra_preflight_reads=0,
        phases=[
            dict(task="beta.legacy-reference", exact_members=24, bytes_per_pass=22493034, months=277,
                checks=["same-buffer SHA", "unique contiguous legacy months", "wire version and per-month actual model clock",
                        "actual publication and availability NULL before V1 strips metadata", "zero old tail formula invocations"]),
            dict(task="beta.tail.2021-01", exact_members=64, bytes_per_pass=3918581, eligible_market_rows=118996,
                checks=["frozen full native market", "each input's true reference clock and price-quality roles",
                        "unique month atomic result and independent C tail"]),
            dict(task="beta.representative-target", exact_members=2, bytes_per_pass=861296, independent_target_keys=34,
                old_file=old["older_monthly"]["44"], new_file=old["new_monthly"]["44"],
                checks=["same 861296 B buffers, V16 8 existing columns plus two seam fields",
                        "whole carrier row counts, native and role, retained actual observation month uniqueness",
                        "2020-12/2021-01 date/closeadj/model clock only for comparable predecessor rows",
                        "unpaired seam rows explicitly counted; no old/new physical ordinal equality assumed",
                        "like-for-like model month and score checks; actual timestamps stay NULL",
                        "no future month used; then V2 last 120 then 72, intercept and defined continuity/quality"]),
        ],
        representative_device_budget=dict(producer_prepared_bytes=producer, independent_check_prepared_bytes=producer,
                     no_retry_prepared_bytes=2*producer, one_extra_source_pass_for_each_task_upper=3*producer,
                     rss_per_process=1<<30, threads=2, output_per_task=64<<20, reserve=8<<30,
                     timeout_seconds=1800, production_slots=1, validation_slots=1),
        full=dict(months=192, targets=489677, late_unknown=65, prespecified_sample=12352,
                  representative_all=34, overlap=1, distinct_checked_if_all_complete=12385,
                  no_retry_prepared_bytes=formal_normal,
                  one_extra_source_pass_per_compute_task_upper=formal_normal//2*3,
                  max_per_task_output_times_tasks=126*(64<<20)),
        previous_fixed_202012_score="2021-01-04T21:00:00+00:00",
        full_axis_202012_score="2021-01-04T21:00:01+00:00",
        reference_jan2021_clock="2021-02-01T21:00:00+00:00",
        target_jan2021_clock="2021-02-01T21:00:01+00:00",
        first_run_disposition="Needs representative adoption and runtime evidence before release; use one approved activation for a schedule.",
        control_and_small_reference_reads="Reported separately from bound prepared bytes. Independent proof is a separate checker pass."
    ))
    names = ["README.md","adapter.py","checkpoint.py","configure.py","test_checkpoint.py","freeze.py",
             "activation_preview.json","scheduler_preview_policy.json","scheduler_preview_representative.json",
             "scheduler_preview_full.json","PREVIEW_BINDINGS.json","REPRESENTATIVE_PREFLIGHT.json",
             "representative_dry.json","representative_dry.log","full_dry.json","full_dry.log","disabled_attempt.log",
             "artificial_attempt1.json","artificial_attempt1.log","artificial_attempt2.json","artificial_attempt2.log",
             "artificial_attempt3.json","artificial_attempt3.log"]
    manifest=save(ROOT/"delivery_manifest.json",dict(
        status="FROZEN_ARTIFICIAL_CHECKPOINT_CANDIDATE", base_manifest=v1, precheck=precheck,
        members={n:bytes_pin(ROOT/n) for n in names}, no_real_output=True))
    ready=save(ROOT/"READY.json",dict(status="READY_FOR_INDEPENDENT_ARTIFICIAL_ACCEPTANCE", manifest=manifest,
        real_execution_enabled=False, proof=bytes_pin(ROOT/"artificial_attempt3.json"),
        test_parent_pid=check["pid"], representative_tasks=3, all_tasks=126,
        representative_numeric_fixture=34, full_target_keys=489677,
        old_live_state_touched=False, effectiveness_started=False))
    assert bytes_pin(ROOT/"delivery_manifest.json")==manifest
    manifest_json=json.loads((ROOT/"delivery_manifest.json").read_bytes())
    assert all(bytes_pin(ROOT/name)==member for name,member in manifest_json["members"].items())
    print(json.dumps(dict(ready=ready, manifest=manifest, members=len(names), v1_members=len(contents), pid=__import__("os").getpid())))


if __name__ == "__main__":
    main()
