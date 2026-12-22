"""Inspect actual frozen values and clocks from previously accepted annual buckets."""
import argparse
import csv
from collections import Counter
from datetime import datetime, timedelta
from functools import lru_cache
import gzip
import json
import math
from pathlib import Path
import struct

import pyarrow.parquet as pq

from monthly_jkp_first import ROOT, NATIVE, sha
from quant_pilot import pilot_inputs


MARKET7 = ("JKP-EXT251:rvolhl_21d", "JKP153:bidaskhl_21d", "OSAP:2026.10:BidAskSpread",
           "OSAP:2026.10:High52", "OSAP:2026.10:MaxRet", "OSAP:2026.10:ReturnSkew",
           "OSAP:2026.10:VolumeTrend")
HIGH52 = "OSAP:2026.10:High52"
HIGH52_VERSION = "OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P"
HIGH52_METADATA = NATIVE.parent / "B_MONTH56输出说明修正_v41/metadata_mapping.json"
HIGH52_METADATA_SHA256 = "9b23f4bc7c67f2c504f853d3ebd0fd96a3764abd559c20a544cd9ce898b10916"


@lru_cache(maxsize=1)
def high52_version_binding():
    assert sha(HIGH52_METADATA) == HIGH52_METADATA_SHA256
    return json.loads(HIGH52_METADATA.read_text())["sources"][HIGH52]


def high52_proved_registration(description):
    proof = high52_version_binding()
    return (
        description["source_id"] == HIGH52
        and proof["native_project_version"] == HIGH52_VERSION
        and description["project_version"] == proof["approved_project_version"]
        and description["registration_scope_project_version"] == proof["approved_project_version"]
        and description["source_version"] == proof["source_version"]
        and description["parameters"] == proof["parameters"]
        and description["component_id"] in proof["components"]
        and description["input_role_units"] == proof["input_role_units"]
        and description["unit_basis"] == proof["output_unit"]
        and proof["cfacpr_applied_again"] is False
    )


def checked(pin):
    path = Path(pin["path"])
    assert path.stat().st_size == pin["bytes"] and sha(path) == pin["sha256"], path
    return path


def clock(value):
    return datetime.fromisoformat(value)


def source_lineage(ready):
    binding = json.loads(checked(ready["compute_binding"]).read_text())
    return prepared_lineage(binding["prepared_manifest"])


def prepared_lineage(prepared_pin):
    prepared = json.loads(checked(prepared_pin).read_text())
    complete = json.loads(checked(prepared["input_complete"]).read_text())
    pin, = [item for item in complete["controls"] if Path(item["path"]).name == "source_read_ledger.json"]
    ledger = json.loads(checked(pin).read_text())
    descriptor, = [item for item in ledger["controls"] if Path(item["path"]).name == "source_descriptor.json"]
    descriptor_path = Path(descriptor["path"])
    stat = descriptor_path.stat()
    assert descriptor["identity_after"][2:] == [stat.st_size, stat.st_mtime_ns]
    contract = json.loads(descriptor_path.read_text())
    inherited = contract["source"]
    current = pilot_inputs.store_manifest()["source"]
    assert (inherited["source_path"], inherited["source_bytes"], inherited["source_mtime_ns"],
            inherited["source_rows"], inherited["source_row_groups"]) == tuple(
                current[k] for k in ("path", "bytes", "mtime_ns", "footer_rows", "row_groups"))
    store = contract["bindings"]["B_store_manifest"]
    assert Path(store["path"]) == pilot_inputs.daily_store() / "manifest.json"
    assert sha(Path(store["path"])) == store["sha256"]
    if "legacy_B5_or_overlay_opens" in ledger:
        assert ledger["legacy_B5_or_overlay_opens"] == 0
    else:
        assert ledger["B5_preseparation_opened"] == ledger["B5_overlay_opened"] == 0
    return {"prepared_manifest_sha256": prepared_pin["sha256"],
            "source_read_ledger_sha256": pin["sha256"], "source_file_id": inherited["source_file_id"],
            "snapshot_id": inherited["source_snapshot_id"], "store_manifest_sha256": store["sha256"],
            "basis": "same pinned store manifest and source metadata"}


def read_rosters(year):
    for month in range(1, 13):
        period = year * 100 + month
        path = ROOT / "runs" / f"pilot6-{period}-delayed-v1"
        with (path / "raw_factors.csv").open(newline="") as stream:
            ids = {int(row["security_id"].split(":")[1]) for row in csv.DictReader(stream)}
        assert len(ids) == 400
        receipt = json.loads((path / "receipt.json").read_text())
        yield period, ids, clock(receipt["cutoff"])


def accepted():
    events = ROOT.parent / "因子研究与量化选股/中控/新中控接手_2026-12-01/验收记录.jsonl"
    output = {}
    with events.open() as stream:
        for line in stream:
            entry = json.loads(line)
            if entry.get("event") != "MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2":
                continue
            slot, = entry["slots"]
            assert slot not in output
            output[slot] = entry["evidence"]
    return output


def inspect(bucket, year, evidence, rosters, group="JKP31", *, on_target=None):
    slot = f"month61.{bucket:02d}.{year}"
    checked(evidence["acceptance"])
    receipt_path = checked(evidence["receipt"])
    receipt = json.loads(receipt_path.read_text())
    assert receipt["task_id"] == slot and receipt["complete"] and receipt["status"] == "passed"
    artifacts = {item["path"]: item["sha256"] for item in receipt["artifacts"]}
    ready_path, = [Path(path) for path in artifacts if Path(path).name == "RESULT_READY.json"]
    assert sha(ready_path) == artifacts[str(ready_path)]
    ready = json.loads(ready_path.read_text())
    assert ready["scope"] == slot and ready["key_count"] == evidence["formal_keys"]
    lineage = source_lineage(ready)
    plan = json.loads(checked(ready["plan"]).read_text())
    return inspect_commits(bucket, slot, plan, ready["commits"], artifacts, rosters, group, on_target,
                           lineage, evidence["acceptance"], evidence["receipt"], evidence["independent_samples"])


def inspect_commits(bucket, slot, plan, commits, artifacts, rosters, group, on_target,
                    lineage, acceptance, independent_receipt, independent_samples):
    observed = plan["exact_scope"]["membership"]
    sampled = {int(period): set(ids) for period, ids in plan["independent_sample"]["by_month"].items()}
    plan_path = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json"
    factor_plan = json.loads(plan_path.read_text())
    if group == "NOMINAL2":
        ids = ("JKP153:prc", "OSAP:2026.10:Price")
        specs = {s: {"accepted_input_project_version": factor_plan["economic8"][s]["project_version"]} for s in ids}
    elif group == "MARKET7":
        specs = {s: {"accepted_input_project_version": factor_plan["economic8"][s]["project_version"]}
                 for s in MARKET7 if s in factor_plan["economic8"]}
        specs[HIGH52] = {"accepted_input_project_version": HIGH52_VERSION}
        assert set(specs) == set(MARKET7)
    else:
        specs = {s: p for s, p in factor_plan["monthly48"].items() if p["group"] == group}
    expected = {(period, native, sid) for period, (ids, _) in rosters.items()
                for native in ids & set(observed[str(period)]) for sid in specs}
    target = sum(sum(native % 64 == bucket for native in ids) for ids, _ in rosters.values()) * len(specs)
    seen = set()
    totals = Counter()
    independent_finite = 0
    for pin in commits:
        path = checked(pin)
        assert artifacts[str(path)] == pin["sha256"]
        commit = json.loads(path.read_text())
        dicts = pq.read_table(checked(commit["files"]["dictionaries"])).to_pylist()
        dictionaries = {(row["family"], row["index"]): json.loads(row["bytes"]) for row in dicts}
        facts = pq.read_table(checked(commit["files"]["facts"])).to_pylist()
        assert len(facts) == commit["keys"]
        for row in facts:
            desc = dictionaries["source", row["source"]]
            sid = desc["source_id"]
            key = (row["period"], row["native"], sid)
            if key not in expected:
                continue
            assert key not in seen
            seen.add(key)
            current_version = desc["project_version"] == specs[sid]["accepted_input_project_version"]
            registered_high52 = group == "MARKET7" and sid == HIGH52 and high52_proved_registration(desc)
            if not current_version and not registered_high52:
                totals["older_formula_version"] += 1
                continue
            cause = dictionaries["reason", row["reason"]]
            clocks = dictionaries["clock", row["clock"]]
            if on_target is not None:
                on_target(key, desc, cause, clocks, row.get("raw_bits"), row["native"] in sampled[row["period"]])
            if cause["status"] != "FINITE":
                totals["prior_nonfinite_requires_reason_review"] += 1
                continue
            value = struct.unpack(">d", row["raw_bits"].to_bytes(8, "big"))[0]
            assert math.isfinite(value)
            cutoff = rosters[row["period"]][1]
            assert clock(clocks["signal_available_at"]) == cutoff + timedelta(seconds=1)
            latest = clocks.get("latest_input_available_at")
            if latest and clock(latest) <= cutoff:
                totals["finite_current_formula_recorded_inputs_by_new_cutoff"] += 1
                independent_finite += row["native"] in sampled[row["period"]]
            else:
                totals["missing_or_later_used_input_clock"] += 1
    assert seen == expected and len(seen) == totals.total()
    return {"slot": slot, "target_keys": target, "prior_keys_present": len(seen),
            "not_in_prior_membership": target - len(seen), "counts": dict(totals),
            "acceptance": acceptance,
            "independent_receipt": independent_receipt,
            "same_snapshot_lineage": lineage, "prespecified_finite_target_keys": independent_finite,
            "prespecified_original_sample_size_all61": independent_samples,
            "disposition": "reuse candidate; input-specific clock and independent target coverage remain distinct"}


def inspect_early_bucket00(year, rosters, group, *, on_target=None):
    assert 2021 <= year <= 2024
    stage = NATIVE.parent
    controller = ROOT.parent / "因子研究与量化选股/中控/新中控接手_2026-12-01"
    if year == 2021:
        authority = controller / "A96第五对年度B90独验中控限定验收_v1.json"
        digest = "24df4b5e89628859a71c59743b53e1382ed85137a628cd71a7df2102c073925f"
        status = "PASS_COMPLETE_KEY_STRUCTURE_AND_PRESPECIFIED_SAMPLE_ARITHMETIC_ONLY"
    else:
        authority = controller / "A96最后三年B91及桶00完整年度中控限定验收_v1.json"
        digest = "3971bcc427f4fb9a92ef9fdda5522293090e268faea1e512ef35b6a50f35463f"
        status = "PASS_ALL_YEAR_KEY_STRUCTURE_AND_PRESPECIFIED_NUMERIC_SAMPLES_ONLY"
    assert sha(authority) == digest
    acceptance = json.loads(authority.read_text())
    assert acceptance["status"] == status and not acceptance["effects"]
    independent = json.loads(checked(acceptance["manifest"]).read_text())
    pin, = [p for p in independent["files"] if Path(p["path"]).name == "comparison_summary.json"]
    report = json.loads(checked(pin).read_text())
    summary = report["years"][str(year)]
    pin = summary["comparison"]
    compare = json.loads(checked(pin).read_text())
    assert compare["year"] == year and not any(compare["difference_counts"].values())
    ready = stage / f"A_MONTH61桶00余13年实际核算_v96/year_{year}/RESULT_READY.json"
    body = json.loads(ready.read_text())
    production_manifest = json.loads(checked(body["manifest"]).read_text())
    assert body["result"] in production_manifest["files"]
    result = json.loads(checked(body["result"]).read_text())
    batch, = result["batches"]
    assert batch["year"] == year and batch["bucket"] == 0 and batch["native_exit"] == 0
    assert batch["identity"] == compare["identity"] and batch["actual_keys"] == compare["full_keys"]
    assert [{k: p[k] for k in ("keys", "part", "plain_sha256", "states")} for p in batch["commits"]] == compare["part_receipts"]
    plan = json.loads(checked(batch["plan"]).read_text())
    assert plan["exact_scope"]["keys"] == batch["actual_keys"]
    expected_ready = checked(report["B84_EXPECTED_READY"])
    expected_report = json.loads(expected_ready.read_text())
    assert expected_report["years"][str(year)]["sample_keys"] == compare["numerical_keys"]
    member, = [p for p in expected_report["files"] if p["relative_path"] == "expected_v1/expected_rows.jsonl.gz"]
    expected_rows = checked({**member, "path": str(expected_ready.parent / member["relative_path"])})
    audited = {}
    with gzip.open(expected_rows, "rt") as stream:
        for line in stream:
            period, native, sid, component = json.loads(line)["key"]
            if period.startswith(str(year)):
                audited.setdefault(period, {}).setdefault(native, set()).add((sid, component))
    assert sum(len(keys) for group in audited.values() for keys in group.values()) == compare["numerical_keys"]
    assert all(len(keys) == 61 for group in audited.values() for keys in group.values())
    plan["independent_sample"]["by_month"] = {period: sorted(group) for period, group in audited.items()}
    artifacts = {item["path"]: item["sha256"] for item in batch["output_pins"]}
    commits = [p["commit"] for p in batch["commits"]]
    lineage = prepared_lineage(batch["prepared_input"])
    authority_pin = {"path": str(authority), "sha256": sha(authority), "bytes": authority.stat().st_size}
    return inspect_commits(0, f"month61.00.{year}", plan, commits, artifacts, rosters, group, on_target,
                           lineage, authority_pin, pin, compare["numerical_keys"])


@lru_cache(maxsize=1)
def early_wave_comparisons():
    controller = ROOT.parent / "因子研究与量化选股/中控/新中控接手_2026-12-01"
    approvals = {
        "A103月度61桶01与02全16年完整生产及独验中控验收_v1.json":
            "177fd2613408a20c6d7a7a80f7225a718a9b1e80edc3750549ead694e4ee3fdb",
        "A106_B118月度61年度2021_2022中控限定验收_v1.json":
            "c5d0a3c13a43cfbe38455d864906f356121cac5ab9bda4c3e26beaf52f723887",
        "A106_B118月度61年度2023中控限定验收_v1.json":
            "9f55bc224430e7577d50b2da0e2108ade139621347104342604fa781ac86b4bd",
        "A106_B118月度61年度2024中控限定验收_v1.json":
            "2d2a1d827a1ab4a833a73d22c22a14bb698e60e9c5c47e206813337795e6f94b",
        "A106_B118月度61年度2025中控限定验收_v1.json":
            "049c3e60121b48e8a1178a38a3f5b50f655cc899baedc9e259d76737148adf28",
        "A110_B128月度61桶05与06完整波中控限定验收_v1.json":
            "29cb4de3b3dea4d62963befbdabd3fe8a62935e34be05d76c3f955f0ff391f4b",
        "A114_B136月度61桶07与09完整波中控限定验收_v1.json":
            "1b9c509a29728975fe8f706c02e299e351e3518361a409d7147eb530b2ebd576",
        "A116_B140月度61桶10与11完整波中控限定验收_v1.json":
            "6bdaf9c3322f2a93cf5a37a578740da1977a3fef403260f69b74a80c2653c2c5",
    }
    result = {}

    def add(slot, authority, comparison):
        bucket, year = map(int, slot.split("_"))
        if 2021 <= year <= 2025:
            assert (bucket, year) not in result
            result[bucket, year] = authority, comparison

    for name, digest in approvals.items():
        path = controller / name
        pin = {"path": str(path), "sha256": digest, "bytes": path.stat().st_size}
        root = json.loads(checked(pin).read_text())
        assert not root["effects"]
        if name.startswith("A103"):
            for sub in root["receipts"]:
                receipt = json.loads(checked(sub).read_text())
                manifest = json.loads(checked(receipt["manifest"]).read_text())
                for slot in receipt["jobs"]:
                    if not 2021 <= int(slot[-4:]) <= 2025:
                        continue
                    artifact, = [a for a in manifest["linked_evidence"]
                                 if f"run_{slot}_" in a["path"] and a["path"].endswith("/result.json")]
                    add(slot, pin, artifact)
        elif name.startswith("A106"):
            for slot, row in root["jobs"].items():
                add(slot, pin, row["comparison"])
        elif name.startswith("A114"):
            for sub in root["normal_annual_receipts"]:
                receipt = json.loads(checked(sub).read_text())
                for slot, row in receipt["jobs"].items():
                    add(slot, pin, row["comparison"])
        else:
            if name.startswith("A110"):
                manifest = json.loads(checked(root["independent_manifest"]).read_text())
                summary = manifest["monitor_summary"]
            else:
                summary = root["independent_summary"]
            records = json.loads(checked(summary).read_text())
            assert not records["failed"] and not records["missing"]
            for row in records["results"]:
                assert row["native_exit"] == 0 and not any(row["diff"].values())
                add(row["slot"], pin, row["result"])
    stage = NATIVE.parent

    def pinned_manifest_result(name, digest, folder, slots):
        path = controller / name
        authority = {"path": str(path), "sha256": digest, "bytes": path.stat().st_size}
        receipt = json.loads(checked(authority).read_text())
        assert receipt["status"].startswith("PASS_")
        manifest_path = stage / folder / "delivery_manifest.json"
        assert sha(manifest_path) == receipt["manifest_sha256"]
        manifest = json.loads(manifest_path.read_text())
        if slots == ["00_2025"]:
            comparison, = [p for p in manifest["linked_evidence"]
                           if p["path"].endswith("B_桶002025实际独验_v82/result.json")]
        else:
            member, = [p for p in manifest["files"] if p.get("relative_path") == "result.json"]
            comparison = {**member, "path": str(manifest_path.parent / member["relative_path"])}
        for slot in slots:
            add(slot, authority, comparison)

    pinned_manifest_result("A93桶00三年B82独验中控限定验收_v1.json",
                           "5b28cabaa94a11996127264855d455ba3ba4c38fb293d651189e01f8b35579f2",
                           "B_桶00三年实际独验汇总_v82", ["00_2025"])
    pinned_manifest_result("A83跨期核算B73独验中控限定验收_v1.json",
                           "b2bbcc08101f6436ec367857f0751e3c5b0c12feabf2bd83f2efaf104d9c2c33",
                           "B_A83跨期实际独立比较_v73", ["08_2025"])
    pinned_manifest_result("B78_2021_2022实际独验中控验收_v1.json",
                           "cb3b49a6f521e4f502cb5f92d39159064976d1a0e50f10367bfa27e099e1a8d9",
                           "B_A88后续2021_2022实际比较_v78", ["08_2021", "08_2022"])
    pinned_manifest_result("B78_2023_2024实际独验中控验收_v1.json",
                           "a27e91bb75406908428b890edcc3067df0cec228a18a11548db1b75320dfb294",
                           "B_A88后续2023_2024实际比较_v78", ["08_2023", "08_2024"])
    end_waves = {
        "A98首波六年度B100成功范围中控限定验收_v1.json":
            "c0822b65fbbd75c5f228944984324ca3b18613d2510f65993710e1da1f4bd01d",
        "A98首波桶35两年B103恢复中控限定验收_v1.json":
            "80d216c13afc6f6f648493f657681707d21593db71f1311f600aca94e51ad55f",
        "A98首波最后六年B104及32年全部中控限定验收_v1.json":
            "bb1b07a27e0b2a0d4cf17f3a9fadd9170006beceff9a8d8471db6c71f403a3cc",
    }
    for name, digest in end_waves.items():
        path = controller / name
        pin = {"path": str(path), "sha256": digest, "bytes": path.stat().st_size}
        root = json.loads(checked(pin).read_text())
        manifest = json.loads(checked(root["manifest"]).read_text())
        for slot in root["jobs"]:
            if not 2021 <= int(slot[-4:]) <= 2025:
                continue
            pattern = "44_2021_2022" if slot in ("44_2021", "44_2022") else slot
            comparison, = [p for p in manifest["linked_evidence"] if p["path"].endswith("/result.json")
                           and Path(p["path"]).parent.name.rsplit("_", 1)[0].endswith(pattern)]
            add(slot, pin, comparison)
    assert len(result) == 66
    return result


@lru_cache(maxsize=20)
def samples_by_year(path, size, digest):
    pinned = checked({"path": path, "bytes": size, "sha256": digest})
    years = {}
    with gzip.open(pinned, "rt") as stream:
        for line in stream:
            period, native, source, part = json.loads(line)["key"]
            if "2021" <= period[:4] <= "2025":
                years.setdefault(period[:4], {}).setdefault(period, {}).setdefault(native, set()).add((source, part))
    return years


def inspect_early_wave(bucket, year, rosters, group, *, on_target=None):
    authority, compare_pin = early_wave_comparisons()[bucket, year]
    compare = json.loads(checked(compare_pin).read_text())
    counts = compare["years"][str(year)]
    assert not compare.get("labels_or_effects", compare.get("labels_or_efficacy_runs")) and not any(counts["differences"].values())
    products = {p["path"]: p for p in compare["control_read_events"]
                if Path(p["path"]).name == "production_result.json"}
    matches = [(pin, item) for pin in products.values()
               for item in json.loads(checked(pin).read_text())["batches"]
               if (item["bucket"], item["year"]) == (bucket, year)]
    (production_pin, batch), = matches
    for pin in compare["control_read_events"]:
        if Path(pin["path"]).name == "RESULT_READY.json" and Path(pin["path"]).parent == Path(production_pin["path"]).parent:
            ready = json.loads(checked(pin).read_text())
            assert ready["result"]["sha256"] == production_pin["sha256"]
    assert batch["bucket"] == bucket and batch["year"] == year and batch["native_exit"] == 0
    assert batch["actual_keys"] == counts["full_keys"]
    plan = json.loads(checked(batch["plan"]).read_text())
    assert plan["exact_scope"]["keys"] == batch["actual_keys"]
    events = compare.get("real_output_and_oracle_read_events") or compare["output_oracle_and_reference_read_events"]
    artifacts = {p["path"]: p["sha256"] for p in events}
    for item in batch["output_pins"]:
        # All fact/commit data opened below must be bound by both runs.
        if Path(item["path"]).name in {"commit.json", "facts.parquet", "dictionaries.parquet"}:
            assert artifacts[item["path"]] == item["sha256"]
    expected_pin, = [p for p in events if Path(p["path"]).name == "expected_rows.jsonl.gz"]
    audited = samples_by_year(expected_pin["path"], expected_pin["bytes"], expected_pin["sha256"])[str(year)]
    sample_keys = counts.get("sample_keys") or counts["numerical_keys"]
    assert sum(len(keys) for group in audited.values() for keys in group.values()) == sample_keys
    assert all(len(keys) == 61 for group in audited.values() for keys in group.values())
    plan["independent_sample"]["by_month"] = {period: sorted(group) for period, group in audited.items()}
    lineage = prepared_lineage(batch["prepared_input"])
    return inspect_commits(bucket, f"month61.{bucket:02d}.{year}", plan, [p["commit"] for p in batch["commits"]],
                           artifacts, rosters, group, on_target, lineage, authority, compare_pin, sample_keys)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--annual", action="store_true")
    parser.add_argument("--group", default="JKP31", choices=("JKP31", "OSAP16"))
    args = parser.parse_args()
    jobs = accepted()
    rosters = {y: {p: (ids, cutoff) for p, ids, cutoff in read_rosters(y)}
               for y in (range(2021, 2026) if args.annual else [2025])}
    if not args.annual:
        result = inspect(34, 2025, jobs["month61.34.2025"], rosters[2025], args.group)
        path = ROOT / "handoff" / f"{args.group}旧结果复用样本_34_2025.json"
    else:
        audits, failures = {}, {}
        totals = Counter()
        for slot, evidence in sorted(jobs.items()):
            _, b, y = slot.split(".")
            year = int(y)
            if year not in rosters:
                continue
            try:
                audit = inspect(int(b), year, evidence, rosters[year], args.group)
            except (AssertionError, KeyError, OSError, ValueError) as error:
                failures[slot] = f"{type(error).__name__}: {error}"
                continue
            audits[slot] = audit
            totals.update(audit["counts"])
            totals.update(target_keys=audit["target_keys"], prior_keys_present=audit["prior_keys_present"],
                          not_in_prior_membership=audit["not_in_prior_membership"],
                          prespecified_finite_target_keys=audit["prespecified_finite_target_keys"])
        result = {"totals": dict(totals), "units_read": len(audits), "failures": failures,
                  "units": audits, "older_control_receipt_families_included": False}
        path = ROOT / "handoff" / f"{args.group}旧结果复用核查_2021-2025.json"
    staged = path.with_suffix(".tmp")
    staged.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    staged.replace(path)
    print(json.dumps({k:v for k,v in result.items() if k != "units"}, ensure_ascii=False))
