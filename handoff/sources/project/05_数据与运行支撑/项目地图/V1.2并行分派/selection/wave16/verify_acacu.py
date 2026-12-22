"""Trace the frozen ACACU rejection and its independent membership alias defect."""

import ast
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from csv import DictReader
from datetime import date
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
from traceback import extract_tb
from types import SimpleNamespace
from unittest.mock import patch
from urllib.request import urlopen

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
CONTROL = HERE.parents[2] / "V1.2中控联调"
sys.path[:0] = [str(HERE.parent / "wave14"), str(CONTROL)]
from local_review import checked_bytes, original_open_gate, ref
import historical_03_to_04 as canonical

ID = "SHARADAR:634058"
ENTRY = "2021-06-01"
EXIT = "2021-07-01"
PRIOR_HASH = "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"
MEMBERSHIP_HASH = "15fff84c28e09f3cd7bdbb296f371a524bf1085b532e95b05792e2e93c458407"
NYSE_HISTORICAL = "https://ftp.nyse.com/ShortData"
NYSE_HEADER = ["Date", "Symbol", "Short Exempt Volume", "Short Volume", "Total Volume", "Market"]
ACACU_ALIASES = {"ACACU", "ACACU1", "ACAC.U", "ACAC U", "ACAC UN", "ACACUN", "ACAC/UT"}
WARRANTS = {"ASTRW", "TALKW", "MYPSW"}
EXPECTED_WARRANT_VOLUMES = {
    "N": {"ASTRW": 11500, "TALKW": 1712, "MYPSW": 19},
    "P": {"ASTRW": 11521, "TALKW": 10515, "MYPSW": 2201},
}


def ensure(condition, reason):
    if not condition:
        raise ValueError(reason)


def read_json(reference):
    return json.loads(checked_bytes(reference))


def membership_alias_trace(inputs, review):
    eligibility_ref = read_json(ref(canonical.RESEARCH, canonical.RESEARCH_SHA))["eligibility_ref"]
    master_ref = review["inputs"]["security_master"]
    builder_root = Path(master_ref["path"]).parent.parent
    life_ref = ref(builder_root / "derived/listing_life_boundaries.csv",
                   "d7ed8a024293e262d56a0e7e37aa91b51e10f5e31903be9e89e622e006f68796")
    builder_ref = ref(builder_root / "review_batch_v2/build_membership_v2.py", MEMBERSHIP_HASH)
    license_ref = ref(builder_root.parent / "Sharadar全历史_2026-12-01/DATA_HANDOFF.md")
    inputs.update(eligibility=eligibility_ref, membership_life=life_ref, membership_builder=builder_ref,
                  source_license_handoff=license_ref, research=ref(canonical.RESEARCH, canonical.RESEARCH_SHA))
    for binding in (eligibility_ref, license_ref):
        checked_bytes(binding)
    master = {r["ticker"]: r for r in DictReader(StringIO(checked_bytes(master_ref).decode()))}
    life = {r["ticker"]: r for r in DictReader(StringIO(checked_bytes(life_ref).decode()))}
    tree = ast.parse(checked_bytes(builder_ref))
    main = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main")
    selected_names = {"unit_symbols", "unit_perms"}
    rules = [node for node in main.body if isinstance(node, ast.Assign)
             and any(isinstance(target, ast.Name) and target.id in selected_names for target in node.targets)]
    ensure(len(rules) == 2, "Original unit mapping statements unavailable")
    context = {"bysymbol": master, "life": life}
    exec(compile(ast.Module(body=rules, type_ignores=[]), builder_ref["path"], "exec"), context)
    original, reused = master["ACACU1"], master["ACACU"]
    ensure((int(original["permaticker"]), original["cusips"], original["current_company_cik_candidate"])
           == (634058, "G0103T121", "0001823878"), "Original security master identity drift")
    ensure((int(reused["permaticker"]), reused["cusips"], reused["current_company_cik_candidate"])
           == (638882, "00501A200", "0002013807"), "Later security master identity drift")
    ensure("ACACU" in context["unit_symbols"] and 638882 in context["unit_perms"]
           and 634058 not in context["unit_perms"], "Original bare-symbol alias behavior drift")
    owners = [row for row in life.values() if "ACACU" in row["prior_unit_tickers"].split(";")]
    ensure({row["ticker"] for row in owners} == {"FOXX", "MYPS"}, "Corporate lineage drift")
    keys = [int(row["security_id"].split(":")[1]) for row in review["case_findings"]]
    eligibility = pq.read_table(eligibility_ref["path"], filters=[
        ("score_month", "=", 202105), ("permaticker", "in", sorted(keys + [632451, 638882])),
    ], use_threads=False, pre_buffer=False).to_pylist()
    per_id = {r["security_id"]: r for r in eligibility}
    frozen = per_id[ID]
    ensure(frozen["eligible"] and frozen["eligibility_reason"] == "ELIGIBLE_VENDOR_RECONSTRUCTION"
           and frozen["category_snapshot"] == "Domestic Common Stock Secondary Class"
           and frozen["eligibility_asof_utc"].startswith("2021-05-28")
           and per_id["SHARADAR:632451"]["eligible"] and not per_id["SHARADAR:638882"]["eligible"],
           "Frozen membership or separate ordinary share changed")
    return {
        "status": "CONFIRMED_UPSTREAM_HISTORICAL_UNIT_ALIAS_COLLISION",
        "original_alias_maps_to_later_id": reused["security_id"], "later_cusip": reused["cusips"],
        "later_first_quoted_date": reused["firstpricedate"],
        "original_id": original["security_id"], "original_cusip": original["cusips"],
        "alias_lineages": [{k: row[k] for k in ("ticker", "permaticker", "prior_unit_tickers",
                                                 "common_unit_separation_dates")} for row in owners],
        "original_exclusion_ids_contain_634058": False,
        "original_exclusion_ids_contain_638882": True,
        "frozen_membership_rows": sorted(eligibility, key=lambda r: r["security_id"]),
        "current_period_policy_action": None,
    }


def original_prepare_rejection():
    def isolate_frozen_seat(raw, **kwargs):
        doc = json.loads(raw, **kwargs)
        if isinstance(doc, dict) and "same_pool_benchmark" in doc:
            batch, = [r for r in doc["inputs"]["Mom12m"] if str(r["period"]) == "202105"]
            ensure(batch["entry"][:10] == ENTRY and batch["exit"][:10] == EXIT, "Original cutoff drift")
            batch["weights"] = {ID: "1"}
            schedule = doc["inputs"]["Mom12m"]
            schedule[:] = [batch]
        return doc

    # The real prepare() validates its normal hashes and reads the original
    # target file. The 202105 diagnostic seat is inserted only in memory,
    # before its own source reader runs. No 02 order target is introduced.
    with patch.object(canonical, "json", SimpleNamespace(loads=isolate_frozen_seat)):
        try:
            canonical.prepare()
        except ValueError as exc:
            frames = extract_tb(exc.__traceback__)
            canonical_frames = [(f.name, f.lineno) for f in frames if Path(f.filename) == Path(canonical.__file__)]
            ensure(str(exc) == "SOURCE_OPEN_UNAVAILABLE"
                   and [name for name, _ in canonical_frames] == ["prepare", "at"],
                   f"Wrong original reject branch: {exc}, {canonical_frames}")
            return {"error": str(exc), "canonical_frames": canonical_frames, "new_tradable_packet": None}
    raise ValueError("Original prepare unexpectedly accepted the zero-volume opening")


def volume_file(pair):
    market, day = pair
    url = f"{NYSE_HISTORICAL}/{market}/{market}2021/{market}{day[:6]}/{market}{day}.txt"
    with urlopen(url, timeout=15) as response:
        raw = response.read()
        http_status = response.status
    reader = DictReader(StringIO(raw.decode("ascii")), delimiter="|")
    ensure(reader.fieldnames == NYSE_HEADER and 20_000 < len(raw) < 1_000_000, "NYSE file shape drift")
    targets = ACACU_ALIASES if day == "20210601" else WARRANTS
    rows = [row for row in reader if row["Date"] == day and row["Symbol"] in targets]
    return {"source": url, "date": day, "http_status": http_status, "bytes": len(raw),
            "sha256": sha256(raw).hexdigest(), "target_rows": rows, "has_open_or_trade_timestamp": False}


def main():
    inputs = {"prior_review": ref(HERE.parent / "wave14/review.json", PRIOR_HASH),
              "prior_warrants": ref(HERE.parent / "wave11/warrant_audit.json",
                                    "b5357beda82450a8dc81ff8efa058300f1301f249bae627196191899e2d80d1c")}
    review = read_json(inputs["prior_review"])
    inputs.update({key: review["inputs"][key] for key in
                   ("quotes", "security_master", "frozen_label_202105", "contract", "kibot_raw_myps")})
    for key in ("quotes", "frozen_label_202105", "kibot_raw_myps"):
        checked_bytes(inputs[key])
    contract = read_json(inputs["contract"])
    ensure("no fillability claim" in contract["interpretation"]["zero_volume"], "Frozen quotation policy drift")
    prior_warrants = read_json(inputs["prior_warrants"])
    unit, = [row for row in prior_warrants["findings"] if row["security_id"] == ID]
    ensure(unit["successor_warrant_exact_open"] is None, "An approved warrant open now needs review")
    aliases = membership_alias_trace(inputs, review)
    replay = original_prepare_rejection()
    by_id = {c["security_id"]: c for c in review["case_findings"]}
    keys = sorted(by_id)
    source_rows = pq.read_table(inputs["quotes"]["path"], columns=["permaticker", "date", "open", "zero_volume",
                                                                    "volume", "field_issue_mask"],
                                filters=[("permaticker", "in", [int(k.split(":")[1]) for k in keys]),
                                         ("date", "=", date.fromisoformat(ENTRY))],
                                use_threads=False, pre_buffer=False).to_pylist()
    grid = {(f"SHARADAR:{row['permaticker']}", row["date"].isoformat()): row for row in source_rows}
    ensure(len(grid) == len(keys) == 6, "Frozen comparison entry keys changed")
    gates = original_open_gate(inputs, grid, keys)
    ensure(all(gates[k] == by_id[k]["existing_adapter_entry_gate"] for k in keys), "Six-seat regression changed")
    zero = grid[ID, ENTRY]
    ensure(str(zero["open"]) == "10.65" and not zero["volume"] and zero["zero_volume"], "Zero volume source drift")
    plans = DictReader(StringIO(checked_bytes(inputs["frozen_label_202105"]).decode()))
    labels = {r["security_id"]: r for r in plans if r["horizon_id"] == "1m" and r["security_id"] in by_id}
    ensure(set(labels) == set(keys) and all(not labels[k]["forward_return"]
           and labels[k]["label_status"] == by_id[k]["label_status"] for k in keys), "Frozen status coverage drift")
    inputs["frozen_wealth_status"] = ref(Path(inputs["frozen_label_202105"]["path"]).with_name("wealth_status.csv"))
    with StringIO(checked_bytes(inputs["frozen_wealth_status"]).decode()) as source:
        wealth, = [r for r in DictReader(source) if r["security_id"] == ID and r["horizon_id"] == "1m"]
    ensure(wealth["entry_price"] == "10.65" and wealth["entry_zero_volume"] in {"1", "1.0", "True"}
           and not wealth["exit_price"] and not wealth["entry_wealth"] and not wealth["exit_wealth"]
           and wealth["missing_reason"] == "missing_exact_exit_quote_no_horizon_shortening",
           "Frozen quoted-wealth record drift")
    original_dir = CONTROL / "historical_03_04_run_002"
    replay_dir = HERE / "canonical_03_04_replay"
    artifact_names = ("verification.json", "03_book.json", "04_ledger_input.json", "04_report.json", "ledger.sqlite3")
    matched = {}
    for name in artifact_names:
        left, right = ref(original_dir / name), ref(replay_dir / name)
        ensure(left["sha256"] == right["sha256"], f"Original 03/04 regression differs for {name}")
        matched[name] = {"original": left, "isolated_replay": right}
    stats = read_json(matched["verification.json"]["original"])
    ensure(stats["fills_independently_reconciled"] == 45 and stats["terminal_nav"] == "769.62", "Control replay drift")

    venues = ("NYSEshvol", "ARCAshvol", "Amexshvol", "Chicagoshvol", "Nationalshvol")
    with ThreadPoolExecutor(max_workers=4) as workers:
        reports = list(workers.map(volume_file, [(venue, "20210601") for venue in venues]
                                   + [(venue, "20210701") for venue in venues[:2]]))
    counts = Counter(report["date"] for report in reports)
    ensure(counts == {"20210601": 5, "20210701": 2}
           and all(not r["target_rows"] for r in reports if r["date"] == "20210601"), "NYSE entry evidence changed")
    for report, (expected_market, expected) in zip(reports[-2:], EXPECTED_WARRANT_VOLUMES.items(), strict=True):
        ensure(all(row["Market"] == expected_market for row in report["target_rows"])
               and {row["Symbol"]: int(row["Total Volume"]) for row in report["target_rows"]} == expected,
               "Independent supplemental venue volume changed")

    report = {
        "status": "ISSUES", "inputs": inputs, "scope": "202105 original security ACACU / six-seat regression",
        "entry_rejection": {**replay, "source_row": {**zero, "date": ENTRY},
                            "cause": "Pre-existing opening gate rejects the frozen zero-volume source row",
                            "exchange_open_or_no_open_proven": False},
        "membership_alias_trace": aliases,
        "frozen_entry_gate_comparison": gates,
        "frozen_labels": {k: {"status": labels[k]["label_status"], "formal_return": None} for k in keys},
        "frozen_quoted_wealth_status": {key: wealth[key] for key in
                                        ("entry_price", "entry_zero_volume", "exit_price", "valuation_status",
                                         "missing_reason", "expected_entry_at", "expected_exit_at")},
        "public_economic_terms": unit["public_entitlement_evidence"],
        "successor_common_usd_per_nominal": "7.50", "successor_warrant_official_open": None,
        "public_venue_daily_volume_metadata": reports,
        "canonical_normal_replay": {"stats": stats, "byte_matches": matched},
        "strict_202105_remaining": review["remaining"]["strict_202105"], "frozen_denominator": review["frozen_denominator"],
        "new_formal_labels": 0, "market_open_rows_newly_admitted": 0, "actual_historical_fills_new": 0,
    }
    (HERE / "acacu_evidence.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"original_rejection": replay["error"], "frozen_seats_checked": len(gates),
                      "canonical_03_04_byte_matches": len(matched), "new_open_rows": 0,
                      "published_away_venue_warrant_aggregate_rows": sum(len(r["target_rows"]) for r in reports)}))


if __name__ == "__main__":
    main()
