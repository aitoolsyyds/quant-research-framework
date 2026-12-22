"""Isolated historical common-stock membership candidate using frozen identity evidence."""

from collections import Counter, defaultdict
from csv import DictReader
from datetime import date
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
from itertools import combinations
import json
from pathlib import Path
import re
import sys

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "wave14"), str(HERE.parent)]
from local_review import checked_bytes, ref
from selection import ranked

MONTH = "202105"
END = "9999-12-31"
PRIOR_SHA = "763a00411f39416630262d082a9752490f065dd1ca1d8c59b533c827b5adc9a1"
PINS = {
    "paired": ("derived/paired_historical_events.csv", "8c11df95fcf580d952b5653e36a7cf39389b730d6446905c357bc7e6379167f2"),
    "sessions": ("review_batch_v2/derived/monthly_schedule_inputs.csv",
                 "180cd782f838bb1647d64bbb732129d6b92d1f4ab329ec12196c694ef468289d"),
    "verified_cross_table_aliases": ("derived/cross_table_verified_price_aliases.csv",
                                     "86cb90a44575e939ad28e5611a74be6d3518efb9d8be74ed49fc8a203ccb2b12"),
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def records(binding):
    return list(DictReader(StringIO(checked_bytes(binding).decode())))


def json_file(binding):
    return json.loads(checked_bytes(binding))


def write_json(name, payload):
    (HERE / name).write_text(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def next_day(value):
    return date.fromordinal(date.fromisoformat(value).toordinal() + 1).isoformat()


def summarize_identity(row):
    return {k: row[k] for k in ("ticker", "security_id", "current_company_cik_candidate", "category", "cusips")}


def cusips(row):
    return {value for value in row["cusips"].split() if re.fullmatch(r"[0-9A-Z]{8}[0-9]", value)}


def source_claims(master, life, pairs, actions, public):
    established_unit_edges = {(r["ticker"], r["date"], r["contraticker"])
                              for r in actions if r["action"] == "spacunitseparation"}
    public_units_by_symbol = {r["historical_unit"]: r for r in public.values()}
    pairs_by_owner = defaultdict(list)
    for row in pairs:
        if row["event_family"] == "tickerchange" and row["pair_valid"] == "True":
            pairs_by_owner[row["ticker"]].append(row)
    claims = defaultdict(lambda: defaultdict(list))
    bounds = {}
    rejected_edges = []

    def add(symbol, pid, left, right, basis, firm):
        if symbol and symbol != "N/A" and left < right:
            claim = {"start": left, "end_exclusive": right, "basis": basis, "date_chain_consistent": firm}
            if claim not in claims[symbol][pid]:
                claims[symbol][pid].append(claim)

    def unit_edge(owner, day, alias):
        if (owner, day, alias) in established_unit_edges:
            return True
        known_unit = public_units_by_symbol.get(alias)
        if known_unit is None:
            return False
        old_unit = master[known_unit["historical_snapshot_ticker"]]
        return (old_unit["permaticker"] != master[owner]["permaticker"]
                and old_unit["current_company_cik_candidate"] == master[owner]["current_company_cik_candidate"]
                and known_unit["historical_unit_cusip"] in cusips(old_unit))

    for symbol, row in master.items():
        pid = int(row["permaticker"])
        info = life[symbol]
        start = min(v for v in (info["listed_dates"] + ";" + info["initiated_dates"]).split(";") if v)
        exits = [v for v in info["last_trade_exit_dates"].split(";") if v]
        require(len(exits) <= 1, f"Unexpected exit ambiguity in exact frozen lifecycle: {pid}")
        effective_end = exits[0] if exits else None
        # Last observed quote is a coverage bound only where the vendor flags delisted with no exit event.
        right = next_day(effective_end or info["last_price_date"]) if effective_end or (
            info["isdelisted_current"] == "Y" and info["last_price_date"]) else END
        bounds[pid] = (start, right)
        events = sorted(pairs_by_owner[symbol], key=lambda row: row["date"])
        current = events[0]["from_value"] if events else symbol
        cursor = start
        certain = True
        for event in events:
            day, previous, following = (event[k] for k in ("date", "from_value", "to_value"))
            if unit_edge(symbol, day, previous):
                rejected_edges.append({"owner_id": pid, "date": day, "symbol": previous,
                                       "reason": "UNIT_TO_COMMON_RELATION_IS_NOT_A_SHARED_IDENTITY"})
            else:
                if current != previous:
                    certain = False
                    add(previous, pid, start, right, "unresolved_from_claim", False)
                add(current, pid, cursor, min(day, right), "paired_historical_ticker_event", certain)
            current = following
            cursor = max(cursor, day)
        if current != symbol:
            add(current, pid, cursor, right, "last_paired_value_conflicts_with_master", False)
            add(symbol, pid, start, right, "canonical_date_chain_unresolved", False)
        else:
            add(symbol, pid, cursor, right, "canonical_no_events" if not events else "canonical_after_last_event", True)

    valid_pair_keys = {(r["ticker"], r["date"]) for values in pairs_by_owner.values() for r in values}
    for action in actions:
        symbol, alias, day, pid = (action[k] for k in ("ticker", "contraticker", "date", "permaticker"))
        if (action["action"] == "spacunitseparation" or pid is None or (symbol, day) in valid_pair_keys
                or symbol not in master or unit_edge(symbol, day, alias)):
            continue
        add(alias, pid, *bounds[pid], "unpaired_action_date_unresolved", False)
    for pid, item in public.items():
        add(item["historical_unit"], pid, *bounds[pid], "public_unit_identity_with_frozen_lifecycle", True)
    return claims, bounds, established_unit_edges, rejected_edges


def classify_pairs(identities, claims):
    inventory = []
    for alias, groups in sorted(claims.items()):
        if len(groups) < 2:
            continue
        for left, right in combinations(sorted(groups), 2):
            first, second = identities[left], identities[right]
            records_left, records_right = groups[left], groups[right]
            firm_left = [r for r in records_left if r["date_chain_consistent"]]
            firm_right = [r for r in records_right if r["date_chain_consistent"]]
            overlap = any(max(a["start"], b["start"]) < min(a["end_exclusive"], b["end_exclusive"])
                          for a in firm_left for b in firm_right)
            issuer_a, issuer_b = first["current_company_cik_candidate"], second["current_company_cik_candidate"]
            issuer = ("same_issuer" if issuer_a == issuer_b else "different_issuers") if issuer_a and issuer_b else "issuer_unresolved"
            if not firm_left or not firm_right:
                state = "historical_interval_unresolved"
            elif overlap:
                state = "overlapping_distinct_instruments" if cusips(first) and cusips(second) and (
                    cusips(first).isdisjoint(cusips(second))) else "overlap_security_class_unresolved"
            else:
                # A conflicting unpaired interval is still evidence of an unresolved possible overlap.
                uncertain_overlap = any(
                    max(a["start"], b["start"]) < min(a["end_exclusive"], b["end_exclusive"])
                    for a in records_left for b in records_right
                    if not (a["date_chain_consistent"] and b["date_chain_consistent"]))
                state = "possible_overlap_unresolved" if uncertain_overlap else "non_overlapping_symbol_reuse"
            inventory.append({"alias": alias, "left": summarize_identity(first), "right": summarize_identity(second),
                              "issuer_relation": issuer, "classification": state,
                              "left_claims": records_left, "right_claims": records_right})
    return inventory


def resolve_unit_edges(master, identities, claims, bounds, actions, public):
    resolved = {}
    ambiguous = defaultdict(set)
    decisions = []
    for r in sorted(actions, key=lambda v: (v["date"], v["ticker"], v["contraticker"])):
        if r["action"] != "spacunitseparation":
            continue
        symbol, alias, day = (r[k] for k in ("ticker", "contraticker", "date"))
        owner = master.get(symbol)
        require(owner is not None, f"Unexpected missing unit-separation owner: {symbol}")
        owner_id = int(owner["permaticker"])
        owner_cik = owner["current_company_cik_candidate"]
        qualified, plausible, trace = [], [], []
        for pid, intervals in sorted(claims.get(alias, {}).items()):
            if pid == owner_id:
                continue
            security = identities[pid]
            cik = security["current_company_cik_candidate"]
            active = [item for item in intervals if item["start"] <= day < item["end_exclusive"]]
            firm = any(item["date_chain_consistent"] for item in active)
            same_issuer = bool(cik and owner_cik and cik == owner_cik)
            distinct_cusip = bool(cusips(owner) and len(cusips(security)) == 1
                                  and cusips(owner).isdisjoint(cusips(security)))
            secondary = security["category"] == "Domestic Common Stock Secondary Class"
            proof = pid in public and public[pid]["historical_unit"] == alias
            if active and (same_issuer or not cik or not owner_cik):
                plausible.append(pid)
                if same_issuer and firm and distinct_cusip and (proof or secondary):
                    qualified.append(pid)
            trace.append({"permaticker": pid, "active_at_edge": bool(active), "firm_interval": firm,
                          "same_issuer": same_issuer, "distinct_cusip": distinct_cusip,
                          "secondary_vendor_class": secondary, "public_unit_proof": proof})
        accepted = qualified[0] if len(qualified) == 1 and qualified == plausible else None
        if accepted is not None:
            resolved.setdefault(accepted, []).append((day, owner_id, alias))
        else:
            for pid in plausible:
                ambiguous[pid].add((day, owner_id, alias))
        decisions.append({"date": day, "common_owner_id": owner_id, "frozen_counterparty_id": r["contra_permaticker"],
                          "historical_unit_alias": alias, "matched_unit_id": accepted,
                          "state": "resolved_identity" if accepted is not None else "hold_identity",
                          "candidate_ids": plausible, "candidates": trace})
    for pid, item in public.items():
        require(item["historical_unit_cusip"] in cusips(identities[pid]) and bounds[pid][0] < bounds[pid][1],
                f"Public stable security identity does not match sealed master: {pid}")
    return resolved, ambiguous, decisions


def month_eligibility(binding, filters):
    return pq.read_table(binding["path"], columns=["score_month", "permaticker", "security_id", "eligible",
                                                    "eligibility_reason", "last_month_session"],
                         filters=filters, pre_buffer=False, use_threads=False).to_pylist()


def build_candidate(rows, public, resolved, ambiguous, bounds):
    changes = []
    for row in rows:
        pid, day = row["permaticker"], row["last_month_session"]
        if not row["eligible"] or not (bounds[pid][0] <= day < bounds[pid][1]):
            continue
        if pid in public:
            basis, status = "public_same_security_unit", "EXCLUDED_EXPLICIT_UNIT_SECURITY"
        elif pid in resolved:
            basis, status = "frozen_typed_unit_relation_cik_cusip_interval", "EXCLUDED_EXPLICIT_UNIT_SECURITY"
        elif pid in ambiguous:
            basis, status = "unresolved_unit_identity_relation", "SUSPENDED_UNIT_IDENTITY"
        else:
            continue
        changes.append({"score_month": row["score_month"], "cutoff": day, "security_id": row["security_id"],
                        "permaticker": pid, "prior_reason": row["eligibility_reason"], "candidate_reason": status,
                        "basis": basis})
    return changes


def main():
    inputs = {"wave16": ref(HERE.parent / "wave16/acacu_evidence.json", PRIOR_SHA)}
    prior = json_file(inputs["wave16"])
    inputs.update({k: prior["inputs"][k] for k in ("security_master", "membership_life", "eligibility",
                                                   "source_license_handoff", "contract", "prior_warrants",
                                                   "frozen_label_202105")})
    inputs["research_for_original_target_pins"] = prior["inputs"]["research"]
    contract = json_file(inputs["contract"])
    data_root = Path(inputs["security_master"]["path"]).parent.parent
    inputs.update({k: ref(data_root / rel, digest) for k, (rel, digest) in PINS.items()})
    inputs["actions"] = contract["inputs"]["actions"]
    for k in ("eligibility", "source_license_handoff", "actions"):
        checked_bytes(inputs[k])
    master = {row["ticker"]: row for row in records(inputs["security_master"])}
    identities = {int(row["permaticker"]): row for row in master.values()}
    life = {row["ticker"]: row for row in records(inputs["membership_life"])}
    require(len(master) == len(identities) == len(life) and set(master) == set(life), "Master and life IDs differ")
    action_rows = pq.read_table(inputs["actions"]["path"], columns=["date", "action", "ticker", "contraticker",
                                                                    "permaticker", "contra_permaticker"],
                              filters=[("action", "in", ["spacunitseparation", "tickerchangefrom", "tickerchangeto"])],
                              use_threads=False, pre_buffer=False).to_pylist()
    public = {}
    for row in json_file(inputs["prior_warrants"])["findings"]:
        pid = int(row["security_id"].split(":")[1])
        terms = row["public_entitlement_evidence"]
        public[pid] = {"historical_snapshot_ticker": terms["frozen_unit_ticker"],
                       "historical_unit": row["historical_unit"], "historical_unit_cusip": row["historical_unit_cusip"],
                       "historical_class": row["actual_security_type"], "filed_sources": terms["sources"]}
        require(row["actual_security_type"] == "equity_unit", f"Unexpected security type: {pid}")
    claims, bounds, explicit_edges, rejected = source_claims(master, life, records(inputs["paired"]), action_rows, public)
    corroborated = records(inputs["verified_cross_table_aliases"])
    require(all(int(row["permaticker"]) in claims[row["raw_alias"]] for row in corroborated),
            "A corroborated cross-table alias is absent from the dated action inventory")
    collisions = classify_pairs(identities, claims)
    resolved, ambiguous, decisions = resolve_unit_edges(master, identities, claims, bounds, action_rows, public)
    acacu, = [d for d in decisions if d["historical_unit_alias"] == "ACACU" and d["common_owner_id"] == 632451]
    later, = [d for d in decisions if d["historical_unit_alias"] == "ACACU" and d["common_owner_id"] == 638737]
    require(acacu["matched_unit_id"] == 634058 and acacu["frozen_counterparty_id"] == 638882
            and later["matched_unit_id"] == 638882, "ACACU positive or reused negative fixture failed")
    focus = month_eligibility(inputs["eligibility"], [("score_month", "=", int(MONTH))])
    require(len(focus) == len(master) and sum(r["eligible"] for r in focus) == 2913, "Frozen 202105 population drift")
    focus_by_id = {r["permaticker"]: r for r in focus}
    by_month = {int(r["score_month"]): r["last_month_session"] for r in records(inputs["sessions"])}
    require(len(by_month) == 192 and all(by_month[r["score_month"]] == r["last_month_session"] for r in focus),
            "Frozen membership calendar changed")
    bpac_ids = {636861, 637340, 645703}
    impact_ids = set(public) | set(resolved) | set(ambiguous) | bpac_ids
    history = month_eligibility(inputs["eligibility"], [("permaticker", "in", sorted(impact_ids))])
    require(len(history) == len(impact_ids)*len(by_month)
            and len({(r["permaticker"],r["score_month"]) for r in history}) == len(history)
            and all(by_month[r["score_month"]] == r["last_month_session"] for r in history),
            "Bounded historical membership projection differs")
    changes = build_candidate(history, public, resolved, ambiguous, bounds)
    focus_changes = {r["permaticker"]: r for r in changes if r["score_month"] == int(MONTH)}
    require(focus_changes == {r["permaticker"]: r for r in build_candidate(focus,public,resolved,ambiguous,bounds)}
            and focus_changes[634058]["basis"] == "public_same_security_unit"
            and 632451 not in focus_changes and 638882 not in focus_changes
            and all(focus_by_id[pid]["eligible"] and pid not in focus_changes for pid in (199059, 198508, 110115, 191714)),
            "202105 ACACU/ordinary-control regression failed")
    sec = certify_202105(inputs, identities, focus_changes, by_month[int(MONTH)])
    bpac = verify_bpac(identities, collisions, history)
    known_keys = {(row["permaticker"],row["score_month"]) for row in changes}
    require(not known_keys & {(row["permaticker"],row["score_month"]) for row in bpac["candidate_changes"]},
            "Bullpen proof overlaps existing candidate rows")
    changes.extend(bpac["candidate_changes"])
    write_reports(inputs, contract, focus, focus_changes, changes, history, collisions, decisions, public, claims,
                  explicit_edges, rejected, action_rows, sec, bpac)


def certify_202105(inputs, identities, changes, cutoff):
    binding = ref(HERE / "sec_unit_class_202105.json",
                  "9719b1077fed21c43b0a82e8577ebb9b422c1fb98286f584bc1cad07a66053da")
    inputs["sec_202105_public_class_evidence"] = binding
    proof = json_file(binding)
    require(proof["cutoff"] == cutoff and proof["official_list_as_of"] < proof["official_list_run_date"] < cutoff,
            "SEC reference scope is after the membership cutoff")
    by_cusip = defaultdict(set)
    for pid, security in identities.items():
        for value in cusips(security):
            by_cusip[value].add(pid)
    chains = {int(row["security_id"].split(":")[1]): row for row in proof["exchange_chains"]}
    joined = {}
    for row in proof["confirmed"]:
        pid = int(row["security_id"].split(":")[1])
        master_values = cusips(identities[pid])
        cusip = row["cusip_at_cutoff"]
        require(row["official_class"] == "UNIT" and row["listed_status"] in {"ADDED", "LISTED"}
                and by_cusip[cusip] == {pid} and pid not in joined, f"SEC class identity failed: {pid}")
        if len(master_values) > 1:
            transition = chains[pid]
            active = transition["old_cusip"] if cutoff < transition["effective_date"] else transition["new_cusip"]
            require(cusip == active and {transition["old_cusip"], transition["new_cusip"]} == master_values,
                    f"Exchange CUSIP date was applied to wrong side of transition: {pid}")
        joined[pid] = row
    require(set(joined) == set(changes) and set(chains) == {
        pid for pid in changes if changes[pid]["candidate_reason"] == "SUSPENDED_UNIT_IDENTITY"
    }, "SEC scope must cover the specific 202105 candidates and original holds")
    return joined


def verify_bpac(identities, collisions, history):
    ids = {636861,637340,645703}
    require({pid: cusips(identities[pid]) for pid in ids} ==
            {636861: {"G1792A100"}, 637340: {"G1792A126"}, 645703: {"G1196A102"}},
            "Bullpen/Blueport source identifiers differ")
    overlap, = [row for row in collisions if row["alias"] == "BPAC"
                and row["classification"] == "overlapping_distinct_instruments"]
    require({overlap[part]["security_id"] for part in ("left","right")} == {"SHARADAR:636861","SHARADAR:637340"},
            "Bullpen unit/share distinction missing from claims audit")
    eligible = defaultdict(set)
    candidate = []
    for row in history:
        pid, day = row["permaticker"], row["last_month_session"]
        if pid in ids and row["eligible"]:
            eligible[pid].add(row["score_month"])
            if pid == 637340 and "2022-01-24" <= day < "2023-06-05":
                candidate.append({"score_month": row["score_month"], "cutoff": day,
                                  "security_id": row["security_id"], "permaticker": pid,
                                  "prior_reason": row["eligibility_reason"],
                                  "candidate_reason": "EXCLUDED_EXPLICIT_UNIT_SECURITY",
                                  "basis": "public_contemporaneous_bpac_unit"})
    require(len(candidate) == 17 and {r["score_month"] for r in candidate} == eligible[636861]
            and not eligible[645703], "Bullpen 17-month control regression failed")
    return {"common_set_unchanged": sorted(eligible[636861]), "candidate_changes": candidate,
            "public_aliases": {"Bullpen common": "BPAC", "Bullpen unit": "BPACU", "later Blueport common": "BPAC"},
            "sources": ["https://www.sec.gov/Archives/edgar/data/1856724/000114036122002299/brhc10032986_8k.htm",
                        "https://www.sec.gov/Archives/edgar/data/1856737/000090514822000279/efc22-098_sc13g.htm",
                        "https://www.sec.gov/Archives/edgar/data/1587982/000119312526479458/xslFormNPORT-P_X01/primary_doc.xml"],
            "diagnostic_reason": "Vendor assigns one shared BPAC alias to two concurrent stable IDs; issuer identifies separate BPAC and BPACU."}


def factor_differences(inputs, contract, universes):
    month_dir = Path(inputs["frozen_label_202105"]["path"]).parent
    inputs["scores_202105"] = ref(month_dir / "score_only.csv",
                                "507db86e03fe08cd5adddd581327e45de3ef792aba1c8511038260713e80a51e")
    inputs["metrics_202105"] = ref(month_dir / "per_period.csv",
                                 "2d4cefcb9fe2be14e6d8e283960dd404fbe78602759e0e9acd005bae39b31330")
    inputs["groups_202105"] = ref(month_dir / "groups_gross.csv",
                                "e376abc898b1844895556d424d9a6b17f7bb1d37b2fbcbff33aae1c897eb3a64")
    kernel_path = month_dir.parents[2] / "kernels.py"
    inputs["factor_kernel"] = ref(kernel_path, "dffd21f16d36b15ecb64425cbb405a322fff1945f5269ec31eb6c4c4a069e866")
    checked_bytes(inputs["factor_kernel"])
    spec = spec_from_file_location("wave17_original_kernels", kernel_path)
    kernel = module_from_spec(spec)
    spec.loader.exec_module(kernel)
    labels = pd.read_csv(StringIO(checked_bytes(inputs["frozen_label_202105"]).decode()), dtype={"period_id": str})
    scores = pd.read_csv(StringIO(checked_bytes(inputs["scores_202105"]).decode()), dtype={"period_id": str})
    original_03_research = json_file(inputs["research_for_original_target_pins"])
    frozen_metrics = pd.read_csv(StringIO(checked_bytes(inputs["metrics_202105"]).decode()), dtype={"period_id": str})
    frozen_groups = pd.read_csv(StringIO(checked_bytes(inputs["groups_202105"]).decode()), dtype={"period_id": str})
    schedule = scores[["period_id", "factor_id"]].drop_duplicates()
    index = ["period_id", "factor_id", "horizon_id"]
    measures = ["eligible_total", "eligible_labeled", "n_scored", "n_paired", "label_coverage", "rank_ic",
                "gross_spread", "eligible_baseline", "paired_baseline", "baseline_difference", "matured_unresolved"]
    measured = []
    targets = {}
    summaries = {}
    for case, ids in universes.items():
        names = [f"SHARADAR:{i}" for i in sorted(ids)]
        selected = scores[scores.security_id.isin(names)]
        eligible = pd.DataFrame({"period_id": MONTH, "security_id": names})
        metrics, groups = kernel.evaluate_arithmetic(selected[kernel.SCORE_COLUMNS], labels,
                                                     eligible, contract["rules"], None, schedule)
        metrics = metrics.sort_values(index).reset_index(drop=True)
        keys = index + ["group"]
        groups = groups.sort_values(keys).reset_index(drop=True)
        if case == "frozen":
            expected = frozen_metrics.sort_values(index).reset_index(drop=True)
            group_expected = frozen_groups.sort_values(keys).reset_index(drop=True)
            require(metrics[index].equals(expected[index]) and groups[keys].equals(group_expected[keys])
                    and np.allclose(metrics[measures], expected[measures], atol=1e-14, rtol=1e-12, equal_nan=True)
                    and np.allclose(groups[["formed_count", "labeled_count", "gross_return"]],
                                    group_expected[["formed_count", "labeled_count", "gross_return"]],
                                    atol=1e-14, rtol=1e-12, equal_nan=True), "Frozen 202105 factor metrics did not replay")
        measured.append(metrics[index + measures].assign(case=case))
        counts = labels.loc[labels.security_id.isin(names) & labels.horizon_id.eq("1m"), "label_status"].value_counts()
        require(counts.sum() == len(ids), f"One-month label coverage does not account for variant: {case}")
        summaries[case] = {"eligible_denominator": len(ids), "frozen_one_month_status_counts": counts.to_dict(),
                           "full_same_pool_return": None}
        for factor, rows in selected.groupby("factor_id"):
            score_map = {row.security_id: Decimal(str(row.score)) for row in rows.itertuples()
                         if pd.notna(row.score)}
            names = ranked(score_map, 10)
            key = f"{factor}-{MONTH}.json"
            if case == "frozen":
                path = HERE.parent / "moderator_score_reproduction" / key
                period, = [row for row in original_03_research["inputs"][factor] if row["period"] == MONTH]
                inputs[f"frozen_target_{factor}"] = ref(path, period["target_file_sha256"])
                original = json_file(inputs[f"frozen_target_{factor}"])
                require(names == [item["security_id"] for item in original["target"]["positions"]],
                        f"Frozen 02 positions did not replay: {factor}")
            targets.setdefault(factor, {})[case] = names
    all_metrics = pd.concat(measured, ignore_index=True)
    baseline = all_metrics[all_metrics.case.eq("frozen")][index + measures]
    outcomes = all_metrics.merge(baseline, on=index, suffixes=("", "_frozen"), validate="many_to_one")
    for measure in measures:
        outcomes[f"delta_{measure}"] = outcomes[measure] - outcomes[f"{measure}_frozen"]
    outcomes.to_csv(HERE / "factor_diffs_202105.csv", index=False)
    return {"variants": summaries, "target_ranks_from_frozen_percentiles": targets,
            "raw_factor_scores_regenerated": False, "cross_period_turnover_regenerated": False,
            "frozen_replayed_metric_rows": len(frozen_metrics), "frozen_replayed_group_rows": len(frozen_groups)}


def write_reports(inputs, contract, focus, focus_changes, changes, history, collisions, decisions, public,
                  claims, explicit_edges, rejected, action_rows, sec, bpac):
    eligible = {row["permaticker"] for row in focus if row["eligible"]}
    known_public = {pid for pid, row in focus_changes.items() if row["basis"] == "public_same_security_unit"}
    excluded = {pid for pid, row in focus_changes.items() if row["candidate_reason"] == "EXCLUDED_EXPLICIT_UNIT_SECURITY"}
    held = {pid for pid, row in focus_changes.items() if row["candidate_reason"] == "SUSPENDED_UNIT_IDENTITY"}
    require(known_public <= excluded <= eligible and held <= eligible and not held & excluded,
            "202105 candidate disposition coverage")
    universes = {"frozen": eligible, "prior_public_examples": eligible-known_public,
                 "resolver_before_public_cusip_tiebreak": eligible-excluded,
                 "candidate_sec_verified": eligible-set(sec)}
    factors = factor_differences(inputs, contract, universes)
    fieldnames = ("score_month", "permaticker", "security_id", "last_month_session", "eligible",
                  "eligibility_reason", "resolver_state", "candidate_eligible", "candidate_state",
                  "candidate_basis", "candidate_cusip")
    focus_rows = []
    for r in focus:
        change = focus_changes.get(r["permaticker"], {})
        witnessed = sec.get(r["permaticker"])
        focus_rows.append({**r, "resolver_state": change.get("candidate_reason", r["eligibility_reason"]),
                           "candidate_eligible": r["eligible"] and witnessed is None,
                           "candidate_state": "EXCLUDED_EXPLICIT_UNIT_SECURITY" if witnessed else r["eligibility_reason"],
                           "candidate_cusip": witnessed["cusip_at_cutoff"] if witnessed else "",
                           "candidate_basis": "SEC_2021Q1_UNIT_HISTORICAL_CUSIP" if witnessed else "unchanged_original"})
    pd.DataFrame(focus_rows, columns=fieldnames).sort_values("permaticker").to_csv(HERE / "eligibility_202105.csv", index=False)
    history_out = pd.DataFrame(changes).sort_values(["score_month","permaticker"])
    certified = history_out.score_month.eq(int(MONTH)) & history_out.permaticker.isin(sec)
    history_out["candidate_state_after_scoped_sec_check"] = history_out.candidate_reason
    history_out.loc[certified, "candidate_state_after_scoped_sec_check"] = "EXCLUDED_EXPLICIT_UNIT_SECURITY"
    history_out.to_csv(HERE / "historical_membership_diff.csv", index=False)
    write_json("alias_collisions.json", collisions)
    write_json("unit_resolution.json", {"explicit_edges": decisions, "cross_type_edges_not_used_as_aliases": rejected,
                                        "public_units": public, "historical_bullpen_example": bpac,
                                        "unanchored_action_claims": [r for r in action_rows if r["permaticker"] is None]})
    coverage = {
        "source_securities": len(focus), "canonical_and_historical_symbols": len(claims),
        "unique_potential_collision_symbols": len({r["alias"] for r in collisions}),
        "potential_collision_pairs": len(collisions),
        "collision_states": dict(Counter(r["classification"] for r in collisions)),
        "collision_issuer_relations": dict(Counter(r["issuer_relation"] for r in collisions)),
        "raw_symbol_change_claims_lacking_stable_owner": sum(r["permaticker"] is None for r in action_rows),
        "explicit_unit_events": len(decisions), "distinct_explicit_event_natural_keys": len(explicit_edges),
        "unit_event_states": dict(Counter(r["state"] for r in decisions)),
        "historical_review_keys": len(history), "historical_review_months": len({r["score_month"] for r in history}),
        "historical_changed_months": len({r["score_month"] for r in changes}),
        "historical_changed_rows": dict(Counter(r["basis"] for r in changes)),
        "preserved_noneligible_keys_in_projected_scope": sum(not r["eligible"] for r in history),
        "public_typed_or_held_months": dict(Counter(r["basis"] for r in focus_changes.values())),
        "202105_units_with_cutoff_cusip_and_sec_class": len(sec),
        "202105_prior_held_units_resolved_by_exchange_chains": len(held),
        "scope_bounds": ["Frozen securities master, listed or initiated anchors, verified in-snapshot actions",
                         "Source-effective or estimated dates, no proof of original vendor archive dissemination",
                         "Unowned action rows and contradictory alias edges remain uncertain",
                         "Historical rescoring and wider full-universe history were outside this bounded run"],
    }
    original_incomplete = {634058, 633448, 633449, 110115, 111074, 191714}
    write_json("summary.json", {"status": "ISSUES", "inputs": inputs, "coverage": coverage, "factors": factors,
                                "202105_changes": [{**r, "cutoff_identity": sec[r["permaticker"]],
                                                    "candidate_final_reason": "EXCLUDED_EXPLICIT_UNIT_SECURITY"}
                                                   for r in sorted(focus_changes.values(), key=lambda r:r["permaticker"])],
                                "original_acacu_alias_collision": next(
                                    row for row in collisions if row["alias"] == "ACACU"
                                    and {row["left"]["security_id"],row["right"]["security_id"]}
                                    == {"SHARADAR:634058","SHARADAR:638882"}),
                                "frozen_remaining_strict_same_pool_seats": len(original_incomplete),
                                "candidate_prior_gap_members_retained": sorted(original_incomplete & universes["candidate_sec_verified"]),
                                "formal_membership_changes": 0, "formal_new_labels": 0})
    print(json.dumps({"202105_denominators": {key: len(value) for key,value in universes.items()}, **coverage},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
