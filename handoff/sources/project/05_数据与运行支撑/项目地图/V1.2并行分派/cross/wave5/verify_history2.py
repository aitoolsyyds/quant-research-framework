"""Verify persisted History2 variants and frozen samples without running a producer."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
from decimal import Decimal, localcontext
import fcntl
from fractions import Fraction
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys

import numpy as np


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
BOARD = PROJECT / "因子研究与量化选股"
GOAL = BOARD / "Goal接手推进_2026-12-03"
PIPE = BOARD / "本地自动流水线_2026-12-03"
INDEX = BOARD / "中控/新中控接手_2026-12-01"
MAP = BOARD / "V1.2全量验收"
D88 = BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_History2同供给双版本实际核算_v88"
MEAN, RD = ["OSAP:2026.10:" + name for name in ("MeanRankRevGrowth", "RDAbility")]
ARMS = ("strict_same_provider", "conditional_subpool")
KEYS = ("period_id", "source_id", "security_id", "signal_available_at")


def pin(path, raw=None):
    raw = path.read_bytes() if raw is None else raw
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def checked(ref):
    p = Path(ref["path"])
    assert p.resolve() == p and p.is_relative_to(BOARD), p
    raw = p.read_bytes()
    assert pin(p, raw) == ref, p
    return raw


def document(ref):
    return json.loads(checked(ref))


def key(row):
    return tuple(row[k] for k in KEYS)


def at(text):
    value = datetime.fromisoformat(text)
    assert value.utcoffset() is not None
    return value


def catalog_binding():
    readback_ref = pin(MAP / "factor_scope_readback.json")
    summary = document(readback_ref)
    register_ref = pin(MAP / "frozen_component_register.csv")
    assert register_ref["sha256"] == summary["register_sha256"]
    catalog_ref = pin(PROJECT / summary["catalog"]["path"])
    assert catalog_ref["sha256"] == summary["catalog"]["sha256"]
    records = document(catalog_ref)["records"]
    rows = list(csv.DictReader(checked(register_ref).decode("utf-8-sig").splitlines()))
    grid = {(r["source_id"], r["component"]) for r in rows}
    assert len(rows) == len(grid) == summary["components"] == 578
    assert len(records) == len({r["source_id"] for r in rows}) == summary["definitions"] == 527
    assert grid == {(source, part) for source, entry in records.items() for part in entry["components"]}
    for row in rows:
        entry = records[row["source_id"]]
        assert row["batch"] == entry["batch_id"]
        assert row["catalog_contract_hash"] == entry["contract_hash"]
    selected = [r for r in rows if r["batch"] in ("HISTORY2", "AGEFAM2")]
    assert {(r["source_id"], r["component"], r["batch"]) for r in selected} == {
        (MEAN, "raw_value", "HISTORY2"), (RD, "raw_value", "HISTORY2"),
        ("OSAP:2026.10:FirmAge", "value", "AGEFAM2"), ("OSAP:2026.10:FirmAgeMom", "value", "AGEFAM2"),
    }
    assert not any(r["batch"] == "HISTAGE2" for r in rows)
    return summary, {
        "definitions": 527, "components": 578, "components_in_scope": selected,
        "HISTAGE2_is_not_a_frozen_batch_key": True,
        "inputs": [readback_ref, register_ref, catalog_ref],
    }


def reproduce_rank(row, reference, snapshots, rosters):
    anchor = row["period_id"]
    nodes = [f"HISTORY:{int(anchor[:4])-lag}{anchor[4:]}" for lag in range(1, 6)]
    inputs, old_ranks, census = defaultdict(dict), defaultdict(dict), {}
    with gzip.GzipFile(fileobj=BytesIO(checked(reference))) as stream:
        for line in stream:
            atom = json.loads(line)
            node = atom["node"]
            if atom["source_id"] != MEAN or node not in nodes:
                continue
            assert atom["anchor"] == anchor
            sid = atom.get("security_id")
            if atom["kind"] == "REFERENCE_SCOPE":
                assert node not in census
                census[node] = atom["qualification"]
                assert census[node] == snapshots[node]["counts"]
            elif atom["kind"] == "RANK_MEMBER_INPUT":
                assert sid not in inputs[node]
                inputs[node][sid] = atom["pair"]
            elif atom["kind"] == "RANK_MEMBER_PRIMARY":
                assert sid not in old_ranks[node]
                old_ranks[node][sid] = atom["rank"]

    target_ranks, diagnostics = [], []
    for node in nodes:
        code_row = rosters[node]
        eligible = {f"SHARADAR:{int(x)}" for x in code_row[0][code_row[1] == 1]}
        assert inputs[node].keys() == old_ranks[node].keys() == eligible
        assert len(eligible) == census[node]["ELIGIBLE"]
        ratios = {}
        for sid, pair in inputs[node].items():
            cells = []
            for record in pair:
                cell = record["input"]
                if record["status"] != "VALID_CARRIER" or cell is None or cell["state"] != "VALID":
                    break
                assert cell["source_node"] == record["node"]
                cutoff = snapshots[record["node"]]["node"]["asof_at"]
                assert cell["cutoff"] == cutoff and at(cell["selection_clock"]) <= at(cutoff)
                assert cell["field"] == "revenueusd" and cell["amount_role"] == "OFFICIAL_USD_SCALE_0"
                assert cell["currency"] == "USD" and cell["scale_power10"] == 0
                cells.append(Fraction(cell["value"]))
            if len(cells) == 2 and min(cells) > 0:
                ratios[sid] = cells[0] / cells[1]
        ranked = {sid: i for i, sid in enumerate(
            sorted(ratios, key=lambda sid: (-ratios[sid], int(sid.split(":")[1]))), 1
        )}
        assert ranked == {sid: n for sid, n in old_ranks[node].items() if n is not None}, node
        rank = ranked[row["security_id"]]
        target_ranks.append(rank)
        diagnostics.append({"node": node, "known_eligible": len(eligible), "qualification_unknown": census[node]["UNKNOWN"],
                            "ranked_peers": len(ranked), "target_rank": rank})
    weighted = Fraction(sum(w*r for w, r in zip((5, 4, 3, 2, 1), target_ranks, strict=True)), 15)
    assert weighted == Fraction(row["raw_exact_rational_diagnostic"])
    with localcontext() as ctx:
        ctx.prec = 80
        assert Decimal(row["raw_value"]) == Decimal(weighted.numerator) / Decimal(weighted.denominator)
    return {"target": key(row), "exact": str(weighted), "recorded_decimal": row["raw_value"],
            "ranks": target_ranks, "reference_nodes": diagnostics,
            "ranked_reference_values_compared": sum(item["ranked_peers"] for item in diagnostics),
            "full_reference_pool_confirmed": False}


def alternative(register):
    ready_ref = pin(D88 / "DATA_READY.json")
    delivery_ref = document(ready_ref)["manifest"]
    delivery = document(delivery_ref)
    members = {Path(ref["path"]).relative_to(D88).as_posix(): ref for ref in delivery["members"].values()}
    assert len(members) == 33
    for ref in members.values():
        checked(ref)
    owner = document(delivery["controller_release"])
    native = document(members["native_execution.json"])
    config = document(delivery["adopted_configuration"])
    assert owner["output_directory"] == str(D88) and native["pid"] > 0 and native["exit_code"] == 0
    assert native["release_sha256"] == delivery["controller_release"]["sha256"] and owner["rows_per_arm"] == 32

    pre = document(members["run_v1/premath_snapshot.json"])
    targets = {key(row) for row in config["targets"]}
    assert targets == {key(row) for row in pre["targets"]} and len(targets) == 32
    snapshots = {node["node"]["key"]: node for node in pre["node_order"]}
    with np.load(BytesIO(checked(members["run_v1/premath_rosters.npz"])), allow_pickle=False) as data:
        ids, states = data["native"], data["state"]
    assert states.shape == (69, 21052) and len(set(ids.tolist())) == 21052 and len(snapshots) == 69
    rosters = dict(zip(snapshots, ((ids, row) for row in states), strict=True))
    for node, (_, state) in rosters.items():
        excluded, eligible, unknown = map(int, np.bincount(state, minlength=3))
        assert snapshots[node]["counts"] == {"EXCLUDED": excluded, "ELIGIBLE": eligible, "UNKNOWN": unknown}

    paired = document(members["readback.json"])["paired_rows"]
    by_source = {r["source_id"]: r for r in register["components_in_scope"]}
    finite = []
    states_by_arm = {}
    for arm in ARMS:
        comparison = {key(row[arm]): row[arm] for row in paired}
        got = {}
        for period in sorted({k[0] for k in targets}):
            shard = document(members[f"run_v1/{arm}_{period}.json"])
            for row in shard["rows"]:
                k = key(row)
                assert k not in got and k[0] == period
                got[k] = row
                for field in ("value_status", "reason", "raw_value", "raw_exact_rational_diagnostic",
                              "variant_key", "latest_input_available_at"):
                    assert row[field] == comparison[k][field], (k, field)
                assert row["project_version"] == by_source[row["source_id"]]["frozen_version"]
                assert row["variant_key"] == config["variants"][row["source_id"]][arm]
                assert row["origin"] == "REAL" and row["actual_available_at"] is row["actual_published_at"] is None
                assert at(row["latest_input_available_at"]) <= at(row["signal_available_at"])
                if row["value_status"] == "FINITE":
                    finite.append((arm, row))
                else:
                    assert row["raw_value"] is row["raw_exact_rational_diagnostic"] is None
        assert got.keys() == comparison.keys() == targets
        states_by_arm[arm] = dict(Counter(value["value_status"] for value in got.values()))
    assert states_by_arm == document(members["run_v1/results.json"])["arm_counts"]
    arm, row = finite[0]
    assert len(finite) == 1 and arm == "conditional_subpool" and row["source_id"] == MEAN
    reference = members[f"run_v1/{arm}_{row['period_id']}.reference.jsonl.gz"]
    return {"owner_output_directory": str(D88), "owner_release": delivery["controller_release"],
            "keys_checked": 64, "keys_per_arm": 32, "states_by_arm": states_by_arm,
            "roster_censuses_checked": 69, "references": [ready_ref, delivery_ref, delivery["adopted_configuration"],
                delivery["controller_release"], members["native_execution.json"], reference],
            "historical_native": native, "finite_check": reproduce_rank(row, reference, snapshots, rosters),
            "source_article_or_raw_archive_reopened": False, "strict_variant_credit": 0}


def canonical(summary):
    sys.path.insert(0, str(PIPE / "history2_checkpoint_runtime_v2"))
    import typed

    series = summary["axes"]["OTHER39_History2_formal_state_axis_current"]
    final_ref = pin(Path(series["receipt"]))
    root = document(final_ref)
    assert root["keys"] == series["accepted_keys"] == 979354 and root["months"] == 192
    indexed = document(root["evidence"][0])["records"]
    month_records = [r for r in indexed if r["month"] in ("202511", "202512")]
    assert len(month_records) == 2
    owner = GOAL / "history2_remaining_201907_202512"
    scope = "202511_202512"
    bucket = owner / "runs" / scope
    receipt_folder = owner / "native" / scope
    native, verified_refs = {}, [final_ref, root["evidence"][0], pin(Path(typed.__file__))]
    for phase in ("prepare", "expected", "compute", "check"):
        launch_ref = pin(receipt_folder / f"{phase}.launch.json")
        exit_ref = pin(receipt_folder / f"{phase}.exit.json")
        launch, exit_doc = document(launch_ref), document(exit_ref)
        assert launch["argv"][-3:] == [str(owner / "recover.py"), phase, scope]
        assert exit_doc["pid"] == launch["pid"] and exit_doc["identity"] == launch["identity"]
        assert exit_doc["native_exit"] == 0 and exit_doc["reason"] is None
        native[phase] = {"launch": launch_ref, "exit": exit_ref}
    ready_ref = pin(bucket / "prepared/READY.json")
    ready = document(ready_ref)
    verified_refs.append(ready_ref)
    result = []
    for month_record in month_records:
        month = month_record["month"]
        for ref in month_record["native"]:
            checked(ref)
        payloads = {Path(ref["path"]).name: ref for ref in month_record["payloads"]}
        for ref in payloads.values():
            checked(ref)
        original_comparison = document(month_record["comparison"])
        assert original_comparison["status"] == "CHECKED" and original_comparison["differences"] == []
        assert original_comparison["pid"] == document(native["check"]["exit"])["pid"]
        dto_name = f"{month}.dto.json"
        dto_ref = {"path": str(bucket / "prepared" / dto_name), **ready["members"][dto_name]}
        dto = document(dto_ref)
        task = dto["task"]
        expected = typed.unpack(json.loads(gzip.decompress(checked(payloads[f"{month}.json.gz"]))))["rows"]
        actual_rows = typed.unpack(json.loads(gzip.decompress(checked(payloads[f"{month}.rows.json.gz"]))))["rows"]
        target = {(month, sid, name, task["clock"]) for sid in (MEAN, RD) for name in task["output_ids"]}
        seen = {key(row): row for row in actual_rows}
        assert seen.keys() == target and len(seen) == task["planned_keys"] == len(actual_rows) == month_record["keys"]
        assert {key(row) for row in expected} == {tuple(k) for k in dto["coordinates"]["sample_keys"]}
        assert len(expected) == 48
        states = Counter()
        for row in actual_rows:
            state = row["value_status"]
            states[(row["source_id"], state)] += 1
            assert row["origin"] == "REAL" and row["actual_available_at"] is row["actual_published_at"] is None
            version = root["versions"][row["source_id"]]
            assert all(row[k] == v for k, v in version.items())
            assert at(str(row["latest_input_available_at"])) <= at(str(row["signal_available_at"]))
            v = row["raw_value"]
            assert isinstance(v, Decimal) and v.is_finite() if state == "FINITE" else v is None
        assert states == Counter({(r["source"], r["status"]): r["n"] for r in original_comparison["report"][month]["states"]})
        numeric = []
        for sample in expected:
            got = seen[key(sample)]
            for field in ("value_status", "reason", "latest_input_available_at", "actual_available_at", "actual_published_at"):
                assert got[field] == sample[field], (key(sample), field)
            if sample["value_status"] != "FINITE":
                continue
            assert sample["source_id"] == RD
            with localcontext() as ctx:
                ctx.prec = 100
                exp = Decimal(sample["expected"])
                difference = abs(exp - got["raw_value"])
                tolerance = Decimal("1e-10") + Decimal("1e-8") * abs(exp)
                assert difference <= tolerance
            numeric.append({"key": key(sample), "expected": str(exp), "got": str(got["raw_value"]),
                            "difference": str(difference), "frozen_tolerance": str(tolerance)})
        assert len(numeric) == month_record["finite_sample_cases"]
        result.append({"month": month, "all_keys_checked": len(seen), "original_samples_checked": len(expected),
                       "numeric_checks": numeric, "dto": dto_ref, "payloads": list(payloads.values()),
                       "existing_comparison": month_record["comparison"], "qualified_output_securities": len(task["output_ids"]),
                       "unknown_qualification_outside_targets": task["unknown_outside_targets"]})
    return {"owner_root": str(owner), "owner_output_directory": str(bucket / "calculation"),
            "formal_scope": "already included in 192-month strict fixed-snapshot structural axis",
            "native_phases": native, "months": result, "inputs": verified_refs,
            "new_formal_coverage_keys": 0, "usable_full_reference_pool": False}


def main():
    summary, register = catalog_binding()
    ledger = INDEX / "验收记录.jsonl"
    events = [json.loads(line) for line in ledger.read_bytes().splitlines()]
    formal = [row for row in events if row.get("event") == "OTHER39_HISTORY2_FULL192_MONTH_STATE_OUTPUT_ACCEPTED_V1"]
    assert len(formal) == 1
    exploratory = alternative(register)
    official = canonical(summary)
    assert formal[0]["evidence"] == official["inputs"][0]
    assert not any(str(D88) in json.dumps(row, ensure_ascii=False) and "ACCEPTED" in row.get("event", "")
                   for row in events)
    with (HERE.parents[1] / "v12-heavy.lock").open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            held = False
        except BlockingIOError:
            held = True
    print(json.dumps({
        "status": "PASS_LIMITED_READ_ONLY",
        "component_register": register, "archived_d88_candidate": exploratory, "canonical_strict_readback": official,
        "formal_history2_event": formal[0], "ledger_observed": pin(ledger),
        "heavy_lock_held_at_probe": held, "factor_production_calls": 0, "new_formal_coverage_keys": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
