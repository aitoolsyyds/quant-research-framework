"""Build and verify the isolated D88 HISTORY:201701 conditional qualification row."""
import csv
import importlib.util
import json
import os
import re
from collections import Counter
from datetime import datetime, timezone
from hashlib import file_digest
from html.parser import HTMLParser
from pathlib import Path

import numpy as np

OUT = Path(__file__).resolve().parent
BOARD = OUT.parents[1]
ROOT = BOARD.parents[2]
FACTORS = ROOT / "因子研究与量化选股"
HANDOFF = FACTORS / "Goal接手推进_2026-12-03"
D88 = (FACTORS / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
       / "D_History2同供给双版本实际核算_v88")
V4 = HANDOFF / "reference_pool_CHNR_qualification_materialized_v4"
OFFICIAL = HANDOFF / "reference_pool_CHNR_official_bridge_v2"
NODE = "HISTORY:201701"
CHNR = 119247
INPUTS = {}


def record(path):
    path = Path(path)
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size,
                "sha256": file_digest(stream, "sha256").hexdigest()}


def verify(pin):
    path = Path(pin["path"])
    if str(path) not in INPUTS:
        INPUTS[str(path)] = record(path)
    assert all(INPUTS[str(path)][key] == pin[key] for key in ("bytes", "sha256")), path
    return path


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def tracked(path):
    INPUTS[str(path)] = record(path)
    return read(path)


def save(path, value):
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temp.replace(path)


def raster_row(path, index):
    with np.load(path, allow_pickle=False) as arrays:
        return {key: (arrays[key][index] if arrays[key].ndim == 2 else arrays[key])
                for key in arrays.files if key != "keys"}


def compare(left, right):
    assert left.keys() == right.keys()
    for field in left:
        np.testing.assert_array_equal(left[field], right[field], err_msg=field)


def selected_csv(path, requested, fields):
    result = {}
    with path.open("rb") as stream:
        headers = next(csv.reader([stream.readline().decode("utf-8-sig")]))
        assert set(fields) <= set(headers), path
        for line_no, line in enumerate(stream, start=2):
            if line_no in requested:
                values = next(csv.reader([line.decode("utf-8")]))
                assert len(headers) == len(values), (path, line_no)
                result[line_no] = {field: values[headers.index(field)] or None for field in fields}
                if len(result) == len(requested):
                    break
    assert set(result) == requested, (path, sorted(requested - result.keys()))
    return result


METADATA = {
    "master_line": ("security_master_native.csv", (
        "permaticker", "ticker", "name", "category", "cusips", "figi", "current_company_cik_candidate",
        "firstadded", "lastupdated", "exchange", "siccode")),
    "exchange_line": ("exchange_intervals_vendor_reconstruction.csv", (
        "security_id", "ticker", "start_date", "end_date_inclusive", "exchange", "transition_source")),
    "sic_line": ("sic_intervals_vendor_reconstruction.csv", (
        "permaticker", "ticker", "start_date", "end_date_exclusive", "sic_code", "REIT_policy")),
    "life_line": ("listing_life_boundaries.csv", (
        "permaticker", "ticker", "listed_dates", "initiated_dates", "last_trade_exit_dates",
        "common_unit_separation_dates", "prior_unit_tickers")),
}
MISSING = {
    4: {
        "primary_source_paths": ["SEC EDGAR issuer archive keyed by current CIK candidate and historical issuer",
                                 "Official exchange listing, ticker or security-class notice keyed by historic CUSIP"],
        "missing_fields": ["historic_security_title_and_certificate_type", "same_native_security_identifier",
                           "class_interval_effective_from_and_to"],
        "retest": "Identify ordinary/direct common versus ADR/depositary or other security on Jan 31, tie exact identifier to native id, then rerun original venue, life, SIC and class gates.",
    },
    5: {
        "primary_source_paths": ["Historical SEC submission header or contemporary provider SIC change history",
                                 "Frozen source transition/contradiction evidence for this same native id"],
        "missing_fields": ["unambiguous_historical_sic", "sic_interval_effective_from_and_to",
                           "same_native_security_identifier"],
        "retest": "Bind the historical SIC interval to this native id and resolve any conflict under the adopted SIC6798 proxy before rerunning all qualification gates.",
    },
    8: {
        "primary_source_paths": ["Official Nasdaq and competing venue listing/delisting or symbol change notices",
                                 "Frozen provider forward/reverse venue change chains for this native id"],
        "missing_fields": ["unambiguous_historic_venue", "dated_full_venue_transition_chain",
                           "same_native_security_identifier"],
        "retest": "Resolve conflicting venue transitions for this native id at the node and run the original Nasdaq admission predicate.",
    },
    9: {
        "primary_source_paths": ["Issuer SEC 8-K/IPO prospectus and official exchange listing/separation notice",
                                 "Provider listing-life row and historical old/new CUSIPs"],
        "missing_fields": ["independently_tradeable_common_at_node", "old_new_cusip_and_unit_composition",
                           "actual_separate_trading_start_timestamp"],
        "retest": "Verify exact public tradeable unit or common role using dated official notices, then rerun original unit/life and other qualification gates.",
    },
}
CLOCK_FIELDS = ["actual_published_at", "actual_available_at", "ingested_at"]


def metadata_rows(frozen, unknown_positions, pins):
    result = {}
    for locator, (filename, fields) in METADATA.items():
        path = verify(pins[filename])
        requested = {int(frozen[locator][index]) for index in unknown_positions
                     if frozen[locator][index] > 0}
        values = selected_csv(path, requested, fields)
        result[locator] = (str(path), values)
    return result


def member_metadata(frozen, index, rows):
    native = int(frozen["native"][index])
    located = {}
    for locator, (path, values) in rows.items():
        line = int(frozen[locator][index])
        source_row = values.get(line)
        if source_row:
            identity = source_row.get("security_id") or f'SHARADAR:{source_row["permaticker"]}'
            assert identity == f"SHARADAR:{native}", (native, locator, line, source_row)
        located[locator] = {"source_path": path, "physical_line": line if source_row else None,
                            "observed": source_row}
    return located


class ExtractText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.fragments = []

    def handle_data(self, data):
        self.fragments.append(data)


def official_evidence(warm, node, master):
    release = tracked(OFFICIAL / "RELEASE.json")
    pins = {Path(pin["path"]).name: pin for pin in release["files"]}
    accepts = read(verify(pins["ACCEPTANCE_FACTS.json"]))
    sec = read(verify(accepts["source"]))["filings"]["recent"]
    locators = read(verify(pins["PRIMARY_LOCATORS.json"]))
    attempts = {row["local_name"]: row for row in read(verify(pins["DOCUMENT_HTTP_ATTEMPTS.json"]))}
    native = read(verify(pins["NATIVE_EVENT_MATCH.json"]))
    assert native["native"] == CHNR and native["master_line"] == master["physical_line"] == 3862
    assert str(verify(native["master"])) == master["source_path"]
    assert master["observed"]["ticker"] == "CHNR"
    assert "169406303" in master["observed"]["cusips"].split()
    assert master["observed"]["category"] == "ADR Common Stock"
    assert warm["native"] == CHNR and warm["security_class"] == "DIRECT_COMMON_SHARE"
    assert warm["interval_start"] <= node["date_key"] <= warm["interval_end"]

    documents = {}
    for name, accession in (("SEC_13DA_2006.html", "0001116502-06-000498"),
                            ("SEC_20F_2025.html", "0001553350-26-000083")):
        path = verify(pins[name])
        assert str(verify(locators[name]["raw"])) == str(path)
        attempt = attempts[name]
        assert attempt["status"] == 200 and attempt["sha256"] == pins[name]["sha256"]
        assert attempt["bytes"] == pins[name]["bytes"]
        official_index = sec["accessionNumber"].index(accession)
        accepted = sec["acceptanceDateTime"][official_index]
        assert accepted == accepts["rows"][accession]["acceptanceDateTime"]
        parser = ExtractText()
        parser.feed(path.read_text(encoding="utf-8", errors="replace"))
        normalized = re.sub(r"\s+", " ", " ".join(parser.fragments)).strip()
        for locator in locators[name]["locators"]:
            start = locator["start_character"]
            phrase = locator["exact_normalized_text"]
            assert normalized[start:start + len(phrase)] == phrase, (name, phrase)
        if name == "SEC_13DA_2006.html":
            assert "Common Stock, no par value ( Title of Class of Securities)" in normalized
        else:
            pos = next(x["start_character"] for x in locators[name]["locators"]
                       if x["exact_normalized_text"] == "our only class of outstanding equity securities")
            assert "common shares" in normalized[max(0, pos - 140):pos].lower()
            assert "nasdaq" in normalized[pos:pos + 650].lower()
        documents[name] = {
            "pin": pins[name], "url": attempt["url"], "accession": accession,
            "sec_accepted_at": accepted, "archive_request_at": attempt["attempted_at"],
            "local_independent_verification_at": warm["at"], "locators": locators[name]["locators"],
        }
    return documents


def actual_01_gate(documents, node, target):
    entry = BOARD / "research/real_handoff.py"
    verifier = BOARD.parent / "V1.2_P1共用测试包_1.0.0/verify.py"
    for path in (entry, verifier):
        INPUTS[str(path)] = record(path)
    spec = importlib.util.spec_from_file_location("wave6_actual_01", entry)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    cutoffs = {
        "roster_modeled": node["known_at_model"], "finance_modeled": node["asof_at"],
        "frozen_signal_modeled": target["signal_available_at"],
        "at_late_sec_acceptance": documents["SEC_20F_2025.html"]["sec_accepted_at"],
    }
    results = {}
    for name, doc in documents.items():
        # SEC acceptance supplies an optimistic lower bound for all public fields.
        # The observed local independent verification is a replay proxy, not a PIT claim.
        accepted = doc["sec_accepted_at"]
        row = {"id": doc["accession"], "data": {
            "document_id": doc["accession"], "revision": 1, "published_at": accepted,
            "available_at": accepted, "effective_at": accepted,
            "ingested_at": doc["local_independent_verification_at"],
        }}
        checked = {}
        for purpose, cutoff in cutoffs.items():
            checked[purpose] = {}
            for usage in ("historical_research", "replay"):
                try:
                    checked[purpose][usage] = module.visible_version([row], cutoff, usage)
                except module.p1.Rejection as error:
                    assert str(error) == "EVIDENCE_UNAVAILABLE"
                    checked[purpose][usage] = str(error)
        results[name] = {"input_test_only": row, "outcomes": checked}
    earlier, late = (results[key]["outcomes"] for key in ("SEC_13DA_2006.html", "SEC_20F_2025.html"))
    for clock in ("roster_modeled", "finance_modeled", "frozen_signal_modeled"):
        assert earlier[clock] == {"historical_research": "0001116502-06-000498", "replay": "EVIDENCE_UNAVAILABLE"}
        assert set(late[clock].values()) == {"EVIDENCE_UNAVAILABLE"}
    assert late["at_late_sec_acceptance"] == {
        "historical_research": "0001553350-26-000083", "replay": "EVIDENCE_UNAVAILABLE"}
    return {"entry": str(entry), "contract": str(verifier), "cutoffs": cutoffs,
            "qualification_clock_actuals": {key: node[key] for key in CLOCK_FIELDS[:2]},
            "bound_test_semantics": "Optimistic SEC acceptance for public fields. Observed archival verification as replay proxy. Actual past availability and intake stay null.",
            "scope": "Read-only execution of 01 visibility primitive. No 01 publication or card.",
            "results": results}


def census(state):
    return {label: int(np.count_nonzero(state == i))
            for i, label in enumerate(("EXCLUDED", "ELIGIBLE", "UNKNOWN"))}


def main():
    manifest = tracked(D88 / "delivery_manifest.json")
    frozen_members = manifest["members"]
    frozen_path = verify(frozen_members["run_v1/premath_rosters.npz"])
    snap = read(verify(frozen_members["run_v1/premath_snapshot.json"]))
    d88_index, d88_node = next((i, item) for i, item in enumerate(snap["node_order"])
                              if item["node"]["key"] == NODE)
    node = d88_node["node"]
    frozen = raster_row(frozen_path, d88_index)
    assert len(frozen["native"]) == len(set(frozen["native"])) == 21052
    old_counts = census(frozen["state"])
    assert old_counts == d88_node["counts"]

    ready = tracked(V4 / "READY.json")
    assert ready["pointers_switched"] is ready["factor_production_started"] is False
    release = read(verify(ready["release"]))
    v4_files = {Path(pin["path"]): pin for pin in release["files"]}
    monthly = read(verify(ready["monthly"]))
    monthly_node = monthly["nodes"][NODE]
    assert monthly_node["node"] == node and monthly_node["original_census"] == old_counts
    assert monthly_node["part"] == "D66"
    monthly_index = monthly_node["index"]
    commit = read(verify(v4_files[V4 / "monthly/D66/COMMIT.json"]))
    assert commit["keys"][monthly_index] == NODE
    assert commit["raster"] == v4_files[V4 / "monthly/D66/raster.npz"]
    original_commit = read(verify(commit["original_commit"]))
    assert original_commit["keys"][monthly_index] == NODE
    assert all(original_commit["raster"][key] == commit["original_raster"][key]
               for key in ("bytes", "sha256"))
    original_ready_path = verify(monthly["original_ready"])
    old_axis = {"path": str(original_ready_path.with_name("axis.npz")),
                **read(original_ready_path)["axis"]}
    axes = raster_row(verify(monthly["axis"]), monthly_index)
    compare(axes, raster_row(verify(old_axis), monthly_index))
    compare(frozen, {**axes, **raster_row(verify(commit["original_raster"]), monthly_index)})
    v4_row = {**axes, **raster_row(verify(commit["raster"]), monthly_index)}

    binding = read(verify(ready["binding"]))["payload"]
    warm = read(verify(binding["accepted_type_evidence"]))
    adoption = read(verify(binding["root_materialization_adoption"]))
    assert adoption["native"] == CHNR and adoption["deployed"] is False
    assert adoption["interval"][0] <= node["date_key"] <= adoption["interval"][1]
    source_pins = read(verify(binding["original_source_pins"]))["pins"]
    metadata_pins = {Path(pin["path"]).name: pin for pin in source_pins}
    native_receipt = read(verify(v4_files[V4 / "ROOT_NATIVE_CHAIN_READBACK.json"]))
    verify(native_receipt["execution"])
    verify(native_receipt["array_readback"])
    terminal = read(verify(native_receipt["terminal"]))
    assert terminal["status"].startswith("ALL_NATIVE_PHASES0") and terminal["deployed"] is False

    unresolved_before = np.flatnonzero(frozen["state"] == 2)
    index, = np.flatnonzero(frozen["native"] == CHNR)
    assert (frozen["state"][index], frozen["reason"][index]) == (2, 4)
    metadata = metadata_rows(frozen, unresolved_before, metadata_pins)
    chnr_metadata = member_metadata(frozen, index, metadata)
    assert chnr_metadata["exchange_line"]["observed"]["exchange"] == "NASDAQ"
    assert chnr_metadata["sic_line"]["observed"]["sic_code"] not in ("6798", None)
    docs = official_evidence(warm, node, chnr_metadata["master_line"])
    candidate = {key: values.copy() for key, values in frozen.items()}
    candidate["state"][index], candidate["reason"][index] = 1, 3
    compare(candidate, v4_row)
    assert census(candidate["state"]) == monthly_node["census"]

    proof_dir = HANDOFF / "reference_pool_binary_invariance_proof_v1"
    proposal_release = tracked(proof_dir / "RELEASE.json")
    proof_pins = {Path(pin["path"]).name: pin for pin in proposal_release["pins"]}
    proposal_path = verify(proof_pins["PROPOSED_POLICY_AND_SOURCE_RULES.json"])
    proposal = read(proposal_path)
    proof_index = verify(proof_pins["SOURCE_LINKS_AND_EMPTY_COUNTEREXAMPLES.json"])
    source_links = read(proof_index)
    assert proposal["scope"]["no_unreviewed_earlier_HISTORY_or_all_DAY_extension"]
    assert proposal_release["actual_qualification_changes"] == 0
    empty_sic = {int(item["row"]["permaticker"]): item["physical_line"]
                 for item in source_links["empty_sic_rows"]}
    untouched = []
    for position in np.flatnonzero(candidate["state"] == 2):
        native = int(candidate["native"][position])
        reason = int(candidate["reason"][position])
        evidence = member_metadata(frozen, position, metadata)
        closure = MISSING[reason]
        cik = evidence["master_line"]["observed"]["current_company_cik_candidate"]
        previous = ({"policy": str(proposal_path), "source_index": str(proof_index),
                     "scope": "Reviewed DELAYED node scope only and awaiting adoption."}
                    if native in proposal["scope"]["native_ids"] else None)
        if native in empty_sic:
            assert evidence["sic_line"]["observed"]["sic_code"] is None
            assert evidence["sic_line"]["physical_line"] == empty_sic[native]
        untouched.append({
            "native": native, "ticker": evidence["master_line"]["observed"]["ticker"],
            "reason": snap["axes"]["reason_dictionary"][str(reason)], "source_rows": evidence,
            "timing": dict.fromkeys(CLOCK_FIELDS), "primary_source_paths": closure["primary_source_paths"],
            "missing_fields": closure["missing_fields"] + CLOCK_FIELDS,
            "retest": (closure["retest"] + " Retain actual publication/availability, run 01 at the "
                       "roster cutoff, and verify historical intake for replay before using strict."),
            "issuer_archive_lookup_candidate": f"https://www.sec.gov/edgar/browse/?CIK={cik}" if cik else None,
            "existing_unadopted_proof": previous,
            "empty_sic_counterexample": {"source_index": str(proof_index), "line": empty_sic[native]}
            if native in empty_sic else None,
        })
    group = dict(Counter(row["reason"] for row in untouched))
    assert group == {"UNKNOWN_FOREIGN_CERTIFICATE_TYPE": 224, "UNKNOWN_HISTORICAL_SIC_REIT_SCREEN": 3,
                     "UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION": 5,
                     "UNKNOWN_EXCHANGE_CHAIN_CONFLICT": 1}
    assert len({row["native"] for row in untouched}) == 233
    assert {row["native"] for row in untouched if row["existing_unadopted_proof"]} == {199074, 124754, 197519}

    target = {}
    for arm in ("strict_same_provider", "conditional_subpool"):
        shard = read(verify(frozen_members[f"run_v1/{arm}_201801.json"]))
        selected, = [row for row in shard["rows"]
                     if row["security_id"] == "SHARADAR:109765"
                     and row["source_id"].endswith(":MeanRankRevGrowth")]
        assert selected["actual_published_at"] is selected["actual_available_at"] is None
        target[arm] = {key: selected[key] for key in (
            "security_id", "period_id", "value_status", "reason", "raw_value",
            "raw_exact_rational_diagnostic", "signal_available_at",
            "actual_published_at", "actual_available_at", "diagnostic")}
    strict = target["strict_same_provider"]
    assert strict["value_status"] == "HELD" and strict["raw_value"] is None
    assert strict["reason"] == "HELD_UNKNOWN_RANK_DISTRIBUTION"
    assert target["conditional_subpool"]["raw_exact_rational_diagnostic"] == "19442/15"
    clocks = actual_01_gate(docs, node, strict)

    output = OUT / "conditional_HISTORY_201701.npz"
    tmp = output.with_name(output.stem + ".tmp.npz")
    np.savez_compressed(tmp, **candidate, node=np.array(NODE))
    tmp.replace(output)
    with np.load(output, allow_pickle=False) as written:
        assert written["node"].item() == NODE
        compare(candidate, {key: written[key] for key in candidate})
        for key in candidate:
            changed = frozen["native"][written[key] != frozen[key]].tolist()
            assert changed == ([CHNR] if key in {"state", "reason"} else []), key
    save(OUT / "unresolved_members.json", {
        "node": node, "strict_unknown_count": 234, "conditional_unknown_count": 233,
        "conditional_unknown_by_reason": group, "strict_only_unknown_native": CHNR,
        "strict_chnr_missing_fields": MISSING[4]["missing_fields"] + CLOCK_FIELDS,
        "strict_chnr_retest": "Find official 2017-effective class/venue and same-native continuity evidence plus actual availability at 2017-01-31T21:00:00Z.",
        "primary_source_path_semantics": "Search routes for as-yet unlocated primary evidence. Existing frozen paths, physical row locators and file hashes are supplied separately.",
        "members": untouched,
    })
    save(OUT / "readback.json", {
        "status": "PASS_ISOLATED_CONDITIONAL_ONE_MEMBER_STRICT_HELD", "node": node,
        "d88_node_index": d88_index, "d66_v4_node_index": monthly_index,
        "full_axis_keys_compared": len(frozen["native"]),
        "strict_census": old_counts, "conditional_candidate_census": census(candidate["state"]),
        "changed": [{"native": CHNR, "ticker": "CHNR", "state": [2, 1], "reason": [4, 3],
                     "source_rows": chnr_metadata, "source_class": warm["security_class"],
                     "condition": warm["conditional_assumptions_retained"],
                     "strict_state": 2}],
        "documents": docs, "actual_01_clock_readback": clocks, "frozen_factor_rows": target,
        "prior_v4_native_terminal": terminal, "formal_credit": 0, "strict_usable_added": 0,
        "factor_rank_recomputed": False, "runner_pid": os.getpid(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "inputs": sorted(INPUTS.values(), key=lambda pin: pin["path"]),
    })
    print(f"PASS {NODE}: {len(frozen['native'])} native keys, CHNR only, "
          "233 conditional unknown, 234 strict unknown, original strict target HELD")


if __name__ == "__main__":
    main()
