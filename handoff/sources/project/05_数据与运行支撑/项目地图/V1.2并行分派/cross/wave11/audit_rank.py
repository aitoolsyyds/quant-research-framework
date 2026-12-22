"""Fixed-threshold audit of D88 MeanRankRevGrowth 201801, target 109765."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
from fractions import Fraction
import gzip
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

OUT = Path(__file__).resolve().parent
LANE = OUT.parent
SPEC = spec_from_file_location("wave6_helpers", LANE / "wave6/patch_history_node.py")
frozen = module_from_spec(SPEC)
SPEC.loader.exec_module(frozen)
D88 = frozen.D88
MEAN = "OSAP:2026.10:MeanRankRevGrowth"
TARGET = "SHARADAR:109765"
PERIOD = "201801"
RANK_NODES = tuple(f"HISTORY:{y}01" for y in range(2017, 2012, -1))
LAG_NODES = tuple(f"HISTORY:{y}01" for y in range(2016, 2011, -1))
WEIGHTS = dict(zip(RANK_NODES, (5, 4, 3, 2, 1), strict=True))
LINKS = dict(zip(RANK_NODES, LAG_NODES, strict=True))
ORD = "parquet_physical_ordinal"
SID = "native_security_id"


def obj(pin):
    return frozen.read(frozen.verify(pin))


def src(pin):
    return frozen.verify(pin).read_bytes()


def module(name, pin):
    spec = spec_from_file_location(name, frozen.verify(pin))
    result = module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def native(sid):
    return int(sid.split(":")[1])


def score(pair):
    values = []
    for entry in pair:
        cell = entry["input"]
        if entry["status"] != "VALID_CARRIER" or cell is None or cell["state"] != "VALID":
            return None
        values.append(Fraction(cell["value"]))
    return values[0] / values[1] if min(values) > 0 else None


def nonpositive(pair):
    return any(entry["status"] == "VALID_CARRIER" and entry["input"] is not None
               and entry["input"]["state"] == "VALID" and Fraction(entry["input"]["value"]) <= 0
               for entry in pair)


def ahead(ratio, sid, threshold):
    return ratio > threshold or (ratio == threshold and native(sid) < native(TARGET))


def baseline(members, roster_path, snapshots):
    path = frozen.verify(members["run_v1/conditional_subpool_201801.reference.jsonl.gz"])
    anchor_rows = obj(members["run_v1/conditional_subpool_201801.json"])["rows"]
    target, = [r for r in anchor_rows if r["security_id"] == TARGET and r["source_id"] == MEAN]
    strict, = [r for r in obj(members["run_v1/strict_same_provider_201801.json"])["rows"]
              if r["security_id"] == TARGET and r["source_id"] == MEAN]
    assert target["value_status"] == "FINITE"
    assert strict["value_status"] == "HELD" and strict["raw_value"] is None
    assert strict["reason"] == "HELD_UNKNOWN_RANK_DISTRIBUTION"
    assert target["diagnostic"] == strict["diagnostic"]

    target_ranks, inputs, primaries, summary = {}, defaultdict(dict), defaultdict(dict), {}
    with gzip.open(path, "rt") as stream:
        for line in stream:
            row = json.loads(line)
            node = row["node"]
            if row["source_id"] != MEAN or node not in RANK_NODES:
                continue
            sid = row.get("security_id")
            assert row["anchor"] == PERIOD
            if row["kind"] == "RANK_MEMBER_INPUT":
                assert sid not in inputs[node]
                inputs[node][sid] = row["pair"]
            elif row["kind"] == "RANK_MEMBER_PRIMARY":
                assert sid not in primaries[node]
                primaries[node][sid] = {k: row[k] for k in ("primary", "reason", "rank")}
            elif row["kind"] == "REFERENCE_COUNTS":
                assert node not in summary
                summary[node] = row
    with np.load(roster_path, allow_pickle=False) as roster:
        axis = roster["native"]
        assert len(axis) == len(set(axis)) == 21052
        master_lines = roster["master_line"].copy()
        unknowns = {}
        states = {}
        for node, record in snapshots.items():
            i, item = record
            states[node] = roster["state"][i].copy()
            if node not in RANK_NODES:
                continue
            assert summary[node]["node_qualification"] == item["counts"]
            assert summary[node]["lag"] == LINKS[node]
            row = states[node]
            known = {f"SHARADAR:{n}" for n in axis[row == 1]}
            assert known == inputs[node].keys() == primaries[node].keys()
            unknowns[node] = {
                f"SHARADAR:{axis[j]}": {
                    "native_column": int(j), "state": int(row[j]),
                    "reason_code": int(roster["reason"][i,j]), "master_line": int(master_lines[j]),
                    "exchange_line": int(roster["exchange_line"][i,j]), "sic_line": int(roster["sic_line"][i,j]),
                    "life_line": int(roster["life_line"][i,j]),
                } for j in np.flatnonzero(row == 2)
            }
            assert len(unknowns[node]) == item["counts"]["UNKNOWN"]
            ordinal = {sid: index for index, sid in enumerate(
                sorted((sid for sid in known if score(inputs[node][sid]) is not None),
                       key=lambda sid:(-score(inputs[node][sid]),native(sid))), start=1)}
            assert ordinal == {sid: p["rank"] for sid,p in primaries[node].items() if p["rank"] is not None}
            threshold = score(inputs[node][TARGET])
            assert threshold is not None
            target_ranks[node] = {"target_rank": ordinal[TARGET], "threshold_revenue_ratio_exact": str(threshold),
                                  "known_ranked_members": len(ordinal), "known_eligible": len(known),
                                  "frozen_reference_partition": summary[node]["primary_partition"],
                                  "target_pair": inputs[node][TARGET]}
    result = sum((WEIGHTS[n] * target_ranks[n]["target_rank"] for n in RANK_NODES), Fraction(0)) / 15
    assert result == Fraction(target["raw_exact_rational_diagnostic"]) == Fraction("19442/15")
    return strict, target_ranks, inputs, primaries, unknowns, axis.copy(), master_lines, states


def narrow_provider(plan, target_plan, d87, d83, snapshots, axis, master_lines, selected_native):
    base = module("wave11_d81", target_plan["code"]["provider"])
    fix = module("wave11_d87", d87["members"]["provider_v2.py"])
    runtime = base.components(plan, src)
    orig = {record["node"]["key"]: record for record in plan["nodes"]}
    refs = {Path(row["path"]).name: row for row in plan["references"]}
    days, hours = runtime.d57.calendar(src(refs["XNAS_alias_schedule_1971_2026.csv.gz"]))
    close_by_day = {d: i for i,d in enumerate(days)}
    nodes = {}
    for node, (_, item) in snapshots.items():
        prior = orig[node]
        assert prior["node"] == item["node"]
        n = prior["node"]
        session = close_by_day[datetime.fromisoformat(n["date_key"]).date()]
        assert hours[session] == datetime.fromisoformat(n["known_at_model"])
        assert hours[session+1] == datetime.fromisoformat(n["asof_at"])
        nodes[node] = {"node": n, "uses": prior["uses"], "fields": frozenset(prior["necessary_numeric_fields"])}
    positions = {f"SHARADAR:{n}":i for i,n in enumerate(axis)}
    roster = SimpleNamespace(positions=positions, nodes=nodes, origin="REAL")
    routes, master = runtime.d55.identity(src(refs["security_master_native.csv"]), set(positions))
    by_alias = defaultdict(set)
    for sid, route in routes.items():
        for alias in route["tickers"]:
            by_alias[alias].add(sid)
    notices = runtime.d55.notice_candidates(src(refs["financial_nonreliance_notices.csv"]), set(positions), by_alias)
    for sid, j in positions.items():
        rows = master[sid]["master_rows"]
        line = int(master_lines[j])
        if line > 0 and rows and not any(row["csv_record_number"] == line for row in rows):
            master[sid] = {**master[sid], "master_rows": []}
    provider = fix.provider_type(base.HistoryProvider)(runtime, roster, (days, hours), master, routes, notices["selected"])

    selected_aliases = sorted({alias for sid in selected_native for alias in routes[sid]["tickers"]})
    keyset = pa.array(sorted(native(sid) for sid in selected_native), type=pa.int64())
    labelset = pa.array(selected_aliases, type=pa.string())
    witness = {}
    for part, spec in plan["ordered_tape_parts"].items():
        tapes = spec["tapes"]
        facts = pq.ParquetFile(pa.BufferReader(src(tapes["facts"])))
        keys = pq.ParquetFile(pa.BufferReader(src(tapes["keys"])))
        a = facts.read(columns=[SID, "ticker", ORD], use_threads=False)
        b = keys.read(columns=["k0", ORD], use_threads=False)
        assert a[ORD].equals(b[ORD]) and len(a) == len(b) == spec["rows"]
        assert a[SID].type == keyset.type
        mask = pc.or_(pc.is_in(a[SID], value_set=keyset),
                      pc.or_(pc.is_in(a["ticker"], value_set=labelset), pc.is_in(b["k0"], value_set=labelset)))
        count = pc.sum(mask).as_py()
        witness[part] = {"scope_rows": len(a), "selected_rows": count}
        if count:
            quality = pq.ParquetFile(pa.BufferReader(src(tapes["quality"])))
            batch = tuple(source.read(use_threads=False).filter(mask) for source in (facts,quality,keys))
            provider.append_tape(part,batch,*spec["ordinal_range"])
    assert len(witness) == 177 and sum(x["scope_rows"] for x in witness.values()) == 180986
    assert len(provider.ordinal_part) == sum(x["selected_rows"] for x in witness.values())
    assert not provider.coverage  # D88 does not certify missing ARY scope as absent.
    sys.modules["make_plan"] = module("make_plan", d83["members"]["make_plan.py"])
    try:
        engine = module("wave11_d83", d83["members"]["history2.py"])
    finally:
        del sys.modules["make_plan"]
    for pin in target_plan["code"].values():
        frozen.verify(pin)
    math = engine.history_components(target_plan["code"])
    supply = engine.Supply(provider, math, target_plan["anchors"][PERIOD], MEAN, PERIOD)
    return provider, supply, witness, len(selected_aliases)


def projected_pair(provider, supply, node, sid):
    dto, candidates = [], []
    for item in provider.rank_pair(node, LINKS[node], sid):
        key, rp, cell = item["node"], item["carrier"], item["cell"]
        row, _ = supply._candidate(key, sid, rp, item["status"], {"revenueusd":cell} if rp else None)
        selection = None
        if cell is not None:
            expect = provider.roster.nodes[key]["node"]["asof_at"]
            assert cell["source_node"] == key and cell["cutoff"] == expect
            assert cell["currency"] == "USD" and cell["scale_power10"] == 0
            if cell["selection_clock"] is not None:
                assert datetime.fromisoformat(cell["selection_clock"]) <= datetime.fromisoformat(expect)
            selection = {k:cell[k] for k in ("state","reason","field","selection_clock","source_node","cutoff",
                                             "version_ordinals","source_parts","notice_locators","currency","scale_power10")}
            selection["value"] = str(cell["value"]) if cell["value"] is not None else None
        dto.append({"node":key, "reportperiod":rp.isoformat() if rp else None, "status":row[1], "input":selection})
        candidates.append(row)
    ordinary = supply.math.k.rank_cohort({sid:candidates[0]}, {sid:candidates[1]}, [sid])[sid]
    independent = score(dto)
    assert (Fraction(ordinary["ratio"]) if ordinary["ratio"] is not None else None) == independent
    return dto, ordinary


def qualify_sources():
    cases = {}
    for wave, data_file, wanted in (
        ("wave6","readback.json","changed"),
        ("wave7","historical_replay.json","cases"),
        ("wave8","historical_class_clock.json","cases"),
        ("wave10","keg_listing_chain.json","nodes"),
    ):
        result = frozen.tracked(LANE / wave / "RESULT.json")
        pin, = [entry for entry in result["deliverables"] if Path(entry["path"]).name == data_file]
        data = obj(pin)[wanted]
        if wave == "wave7":
            groups = {f"SHARADAR:{key}":item["historical_evidence_state"] for key,item in data.items()}
        elif wave == "wave8":
            groups = {item["native"]:item["public_only_rule_diagnostic"] for item in data.values()}
        elif wave == "wave6":
            groups = {f"SHARADAR:{item['native']}":"CHNR_V4_CONDITIONAL_ELIGIBLE" for item in data}
        else:
            groups = {"SHARADAR:199074":"NYSE_PUBLIC_CANDIDATE_EXCLUDED"}
        for sid, state in groups.items():
            cases[sid] = {"lane":wave,"public_or_conditional_observation":state,"source_pin":pin,
                          "scoped_nodes":sorted(data) if wave == "wave10" else ["HISTORY:201701"],
                          "strict_historical_intake_closed":False}
    return cases


def produce():
    manifest = frozen.tracked(D88 / "delivery_manifest.json")
    members = manifest["members"]
    plan = obj(manifest["exact_readset"])
    cfg = obj(manifest["adopted_configuration"])
    d83, d87 = obj(cfg["frozen_pins"]["D83_producer"]), obj(manifest["D87_producer"])
    target_plan = obj(cfg["frozen_pins"]["target_plan"])
    snapshot = obj(members["run_v1/premath_snapshot.json"])
    wanted = set(RANK_NODES) | set(LAG_NODES)
    snapshots = {v["node"]["key"]:(i,v) for i,v in enumerate(snapshot["node_order"]) if v["node"]["key"] in wanted}
    assert set(snapshots) == wanted
    strict, ranks, known, primaries, unknowns, axis, master_lines, states = baseline(
        members, frozen.verify(members["run_v1/premath_rosters.npz"]), snapshots)
    known_controls = sorted({next(sid for sid,p in primaries[node].items() if p["rank"] == ranks[node]["target_rank"]-1)
                             for node in RANK_NODES})
    universe = set().union(*(set(x) for x in unknowns.values())) | {TARGET} | set(known_controls)
    provider,supply,part_read,alias_count = narrow_provider(plan,target_plan,d87,d83,snapshots,axis,master_lines,universe)
    cases = qualify_sources()
    controls = []
    for node in RANK_NODES:
        previous = next(sid for sid,p in primaries[node].items() if p["rank"] == ranks[node]["target_rank"]-1)
        for sid in (TARGET, previous):
            pair, result = projected_pair(provider,supply,node,sid)
            assert score(pair) == score(known[node][sid]) and score(pair) is not None, (node,sid)
            for raw, saved in zip(pair,known[node][sid],strict=True):
                assert raw["status"] == saved["status"] and raw["reportperiod"] == saved["reportperiod"]
                for field in ("version_ordinals","source_parts","selection_clock","cutoff","state","reason"):
                    assert raw["input"][field] == saved["input"][field], (node,sid,field)
            controls.append({"node":node,"native":sid,"ratio":result["ratio"],"pair":pair})

    detail, result = [], {}
    known_pending = []
    for node in RANK_NODES:
        item = ranks[node]
        total = Counter()
        threshold = Fraction(item["threshold_revenue_ratio_exact"])
        for sid, loc in sorted(unknowns[node].items(),key=lambda x:native(x[0])):
            pair, proof = projected_pair(provider,supply,node,sid)
            ratio = score(pair)
            if ratio is None:
                status = "PROVED_NONPOSITIVE_WITH_FROZEN_CELL" if nonpositive(pair) else "UNRESOLVED_FINANCIAL_PAIR"
            elif ahead(ratio,sid,threshold):
                status = "FINITE_RANKS_BEFORE_TARGET"
            else:
                status = "FINITE_CANNOT_MOVE_TARGET"
            total[status] += 1
            references = cases.get(sid)
            detail.append({"node":node, "lag_node":LINKS[node], "target":TARGET,"native":sid,
                           "rank_threshold_exact":str(threshold), "qualification":loc,
                           "qualification_reason":snapshot["axes"]["reason_dictionary"][str(loc["reason_code"])],
                           "potential_qualification_evidence":references if references and node in references["scoped_nodes"] else None,
                           "rank_input_state":proof["state"],"rank_input_reason":proof["reason"],"pair":pair,
                           "candidate_ratio_exact":str(ratio) if ratio is not None else None,"threshold_class":status})
        for sid, p in primaries[node].items():
            if p["primary"] != "UNRESOLVED":
                continue
            pair = known[node][sid]
            known_pending.append({"node":node,"native":sid,"unresolved_reason":p["reason"],
                                  "nonpositive_exactly_observable_at_frozen_cell":nonpositive(pair),
                                  "pair_statuses":[x["status"] for x in pair]})
        pending = [x for x in known_pending if x["node"] == node]
        assert len(pending) == item["frozen_reference_partition"]["financial_unresolved"]
        existing_financial_uncertain = sum(not x["nonpositive_exactly_observable_at_frozen_cell"] for x in pending)
        before = total["FINITE_RANKS_BEFORE_TARGET"]
        unresolved = total["UNRESOLVED_FINANCIAL_PAIR"]
        rank = item["target_rank"]
        assert sum(total.values()) == len(unknowns[node])
        result[node] = {**item, "per_unknown_outcomes":dict(total), "qualification_unknown_keys":len(unknowns[node]),
                        "candidate_can_raise_rank_with_observed_value":before,
                        "minimal_prunable_worklist_count_for_fixed_threshold":before+unresolved,
                        "eligible_unresolved_present_separately":len(pending),
                        "eligible_financial_unknown_with_potential_increment":existing_financial_uncertain,
                        "ranks_if_all_current_finite_ahead_unknown_admitted":[rank,rank+before],
                        "conservative_rank_envelope_from_qualification_unknown_only":[rank,rank+before+unresolved],
                        "larger_conservative_upper_bound_including_eligible_financial_unknown":rank+before+unresolved+existing_financial_uncertain}

    count = Counter(d["threshold_class"] for d in detail)
    candidates = [d for d in detail if d["threshold_class"] == "FINITE_RANKS_BEFORE_TARGET"]
    assert len(detail) == 1128 and candidates
    reports = [d for d in candidates if d["potential_qualification_evidence"] and
               d["potential_qualification_evidence"]["public_or_conditional_observation"] in
               ("ELIGIBLE_VENDOR_RECONSTRUCTION","CANDIDATE_ELIGIBLE","CHNR_V4_CONDITIONAL_ELIGIBLE")]
    examples = sorted(reports or candidates, key=lambda d:(-WEIGHTS[d["node"]],native(d["native"])))
    example = examples[0]
    witness_statement = {"node":example["node"],"native":example["native"],"ratio":example["candidate_ratio_exact"],
                         "threshold":example["rank_threshold_exact"],"absolute_increment_if_member_admitted":"1",
                         "weighted_increment_if_member_admitted_at_this_node_only":str(Fraction(WEIGHTS[example["node"]],15)),
                         "qualification_evidence":example["potential_qualification_evidence"],
                         "qualification_still_unproved_strict":True}
    example_node = example["node"]
    exact_peers = {sid:pair for sid,pair in known[example_node].items() if score(pair) is not None}

    def audited_rank_with(inputs):
        sides = ({}, {})
        for sid, pair in inputs.items():
            for entry, side in zip(pair, sides, strict=True):
                cell = entry["input"]
                assert entry["status"] == "VALID_CARRIER" and cell["state"] == "VALID"
                row = {"value":cell["value"],"status":"valid_native_fact",
                       "source_ref":{"parquet_physical_ordinal":cell["version_ordinals"],
                                     "cache_source_part_index":cell["source_parts"]},
                       "filing_date":None,"assumed_available_at":cell["selection_clock"],
                       "quality_enum":None,"quality_domain":None}
                side[sid] = ({"cells":{"revenueusd":row}},entry["status"])
        return supply.math.k.rank_cohort(*sides, inputs.keys())[TARGET]["rank"]

    with_example = {**exact_peers,example["native"]:example["pair"]}
    original_kernel_before = audited_rank_with(exact_peers)
    original_kernel_after = audited_rank_with(with_example)
    assert original_kernel_before == result[example_node]["target_rank"]
    assert original_kernel_after == original_kernel_before + 1
    witness_statement["original_kernel_rank_before"] = original_kernel_before
    witness_statement["original_kernel_rank_with_this_member_only"] = original_kernel_after
    admissible_worklist = []
    for row in detail:
        if row["threshold_class"] not in {"UNRESOLVED_FINANCIAL_PAIR","FINITE_RANKS_BEFORE_TARGET"}:
            continue
        qualification = row["potential_qualification_evidence"]
        admissible_worklist.append({
            "node":row["node"], "native":row["native"], "weight":WEIGHTS[row["node"]],
            "threshold_class":row["threshold_class"], "candidate_ratio_exact":row["candidate_ratio_exact"],
            "qualification_reason":row["qualification_reason"], "qualification_evidence":qualification,
            "required":("Historical qualification and intake evidence"
                        if row["threshold_class"] == "FINITE_RANKS_BEFORE_TARGET"
                        else "Historical qualification and a complete positive two-side financial carrier or proof of exclusion"),
        })
    admissible_worklist.sort(key=lambda row:(-row["weight"],row["threshold_class"],native(row["native"])))
    registrations = defaultdict(list)
    for row in detail:
        evidence = row["potential_qualification_evidence"]
        if evidence:
            registrations[row["node"]].append({
                "native":row["native"], "public_or_conditional_observation":evidence["public_or_conditional_observation"],
                "threshold_class":row["threshold_class"],
            })
    scoped_positive = [d for d in reports if d["node"] == "HISTORY:201701"]
    admitted_at_first_node_only = {
        "node":"HISTORY:201701","finite_predecessors":[d["native"] for d in scoped_positive],
        "would_add_to_ordinal_rank":len(scoped_positive),
        "would_add_to_weighted_rank_exact":str(Fraction(WEIGHTS["HISTORY:201701"]*len(scoped_positive),15)),
        "policy":"Illustrative scope of prior isolated public/conditional qualification evidence only. No strict admission.",
    }
    lo = sum(WEIGHTS[n]*r["target_rank"] for n,r in result.items())
    hi_known = sum(WEIGHTS[n]*r["ranks_if_all_current_finite_ahead_unknown_admitted"][1] for n,r in result.items())
    hi = sum(WEIGHTS[n]*r["conservative_rank_envelope_from_qualification_unknown_only"][1] for n,r in result.items())
    hi_joint = sum(WEIGHTS[n]*r["larger_conservative_upper_bound_including_eligible_financial_unknown"] for n,r in result.items())
    report = {"status":"NOT_INVARIANT_CANDIDATE_VALUES_CAN_MOVE_TARGET_STRICT_HELD",
              "anchor":PERIOD,"target":TARGET,"strict":{k:strict[k] for k in ("reason","value_status","raw_value")},
              "unknown_qualification_pairs":len(detail),"unique_unknown_securities":len({r["native"] for r in detail}),
              "outcome_counts":dict(count),"case_example":witness_statement,
              "threshold_worklist_keys":len(admissible_worklist),
              "threshold_worklist_unique_native_ids":len({x["native"] for x in admissible_worklist}),
              "prior_independent_qualification_evidence_by_exact_node":dict(registrations),
              "conditioned_admission_sensitivity_at_single_node":admitted_at_first_node_only,
              "fixed_scope_ordinal_rule":"Strictly positive selected current/lag USD revenue. Descending exact rational ratio; ties by increasing native id. Each admitted predecessor adds one to the target rank.",
              "numerical_policy":"No threshold approximation. Current proofs classify frozen prepared supply only. An unresolved pair is never inferred absent. Ranking candidate admits no new production membership.",
              "bounds_at_fixed_target_pair":{
                  "baseline_exact":str(Fraction(lo,15)),
                  "if_all_finite_potential_predecessors_only_admitted_exact":str(Fraction(hi_known,15)),
                  "outer_upper_from_qualification_unknown_exact":str(Fraction(hi,15)),
                  "outer_upper_also_admitting_unresolved_eligible_financial_peers_exact":str(Fraction(hi_joint,15)),
                  "unresolved_upper_interpretation":"Independent per-key additive upper bound, not a jointly realizable forecast."},
              "nodes":result,"controls_exactly_matching_original_D88":controls,
              "prepared_projection":{"parts":part_read,"selected_native_ids_with_controls":len(universe),
                                     "selected_alias_labels":alias_count,"original_alias_competition_preserved":True,
                                     "original_financial_rows_decoded_for_all_signals":False,
                                     "selected_prepared_rows":len(provider.ordinal_part)},
              "strict_keys_adopted":0,"formal_keys_added":0,
              "inputs":list(frozen.INPUTS.values())}
    return report, detail, known_pending, admissible_worklist


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify",action="store_true")
    args = parser.parse_args()
    report, details, pending, worklist = produce()
    values = {"review.json":report,"unknown_keys.json":details,"eligible_financial_unknown.json":pending,
              "impact_worklist.json":worklist}
    for name, data in values.items():
        path = OUT / name
        if args.verify:
            assert frozen.read(path) == data, name
        else:
            frozen.save(path,data)
    print(f"PASS {len(details)} qualification-unknown keys; {report['outcome_counts']}; "
          f"{len(pending)} distinct eligible financial-unknown keys; strict HELD")
