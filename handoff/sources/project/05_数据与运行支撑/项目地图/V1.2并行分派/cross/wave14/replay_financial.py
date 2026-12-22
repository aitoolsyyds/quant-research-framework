"""Bounded replay of financial holds among D88's already eligible members."""
import argparse
from collections import Counter
import csv
from datetime import datetime
from fractions import Fraction
import gzip
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

import numpy as np

HERE=Path(__file__).resolve().parent
LANE=HERE.parent
SPEC=spec_from_file_location("wave11_supply_adapter",LANE/"wave11/audit_rank.py")
prior=module_from_spec(SPEC)
SPEC.loader.exec_module(prior)
frozen=prior.frozen
D88=frozen.D88
NODE="HISTORY:201701"
LAG="HISTORY:201601"
CURRENT_NOTICE="SHARADAR:197915"
LAG_NOTICE="SHARADAR:192107"
NO_CARRIER="SHARADAR:106420"
TARGET="SHARADAR:109765"
MAIN=(CURRENT_NOTICE,LAG_NOTICE)
CASES=(*MAIN,NO_CARRIER)
MEAN=prior.MEAN


def artifact(wave,name):
    receipt=frozen.tracked(LANE/wave/"RESULT.json")
    pin,=[row for row in receipt["deliverables"] if Path(row["path"]).name==name]
    return frozen.read(frozen.verify(pin)),pin


def sample_trace(d88_members):
    path=frozen.verify(d88_members["run_v1/conditional_subpool_201801.reference.jsonl.gz"])
    known, results = {}, {}
    with gzip.open(path,"rt") as handle:
        for line in handle:
            entry=json.loads(line)
            if entry["node"]!=NODE or entry["source_id"]!=MEAN:
                continue
            if entry["kind"]=="RANK_MEMBER_INPUT":
                known[entry["security_id"]]=entry["pair"]
            if entry["kind"]=="RANK_MEMBER_PRIMARY":
                results[entry["security_id"]]=entry
    assert known.keys()==results.keys() and set(CASES)<=known.keys()
    return known,results


def source_notice_rows(source_path,locators):
    desired={int(key.rsplit(":",1)[-1]) for key in locators}
    result={}
    with source_path.open("rb") as handle:
        head=next(csv.reader([handle.readline().decode("utf-8-sig")]))
        for line_no,row in enumerate(handle,2):
            if line_no not in desired:
                continue
            fields=next(csv.reader([row.decode("utf-8")]))
            assert len(fields)==len(head)
            key=f"D55:NOTICE:{line_no}"
            result[key]={"physical_line":line_no,"row_sha256":sha256(row).hexdigest(),
                         "source_fields":dict(zip(head,fields,strict=True))}
    assert set(result)==locators
    return result


def control_projection(provider,supply,known):
    current,_=prior.projected_pair(provider,supply,NODE,TARGET)
    assert prior.score(current)==prior.score(known[TARGET])
    for a,b in zip(current,known[TARGET],strict=True):
        assert a["reportperiod"]==b["reportperiod"]
        for k in ("version_ordinals","source_parts","selection_clock","cutoff","value","state"):
            assert a["input"][k]==b["input"][k],k
    return current


def collection():
    ledger,pin=artifact("wave11","eligible_financial_unknown.json")
    review,_=artifact("wave11","review.json")
    sensitive=[row for row in ledger if not row["nonpositive_exactly_observable_at_frozen_cell"]]
    assert len(ledger)==1490 and len(sensitive)==1324
    by_node={}
    for node in prior.RANK_NODES:
        all_count=sum(r["node"]==node for r in ledger)
        rows=[r for r in sensitive if r["node"]==node]
        by_node[node]={"weight":prior.WEIGHTS[node],"known_eligible_financial_gaps":all_count,
                       "sensitive":len(rows),"sensitive_reasons":dict(Counter(r["unresolved_reason"] for r in rows))}
    highest={r["native"]:r for r in sensitive if r["node"]==NODE}
    assert set(CASES)<=highest.keys() and len(highest)==237
    return highest,by_node,pin,review


def version_evidence(provider,plan,node,sid,rp):
    cutoff=datetime.fromisoformat(provider.roster.nodes[node]["node"]["asof_at"])
    exact=provider.rows[sid].get(rp,())
    seen=[]
    for v in exact:
        fact=v["fact"]
        value=fact.get("revenueusd")
        part=provider.ordinal_part[v["ordinal"]]
        evidence=plan["ordered_tape_parts"][part]["tapes"]
        bound_clock=v["clock"]
        seen.append({"prepared_part":part,"physical_ordinal":v["ordinal"],"body_pins":evidence,
                     "native_id_decoded":v["decoded_native_id"],"native_resolver_target":v["target"],
                     "ticker_on_fact":fact["ticker"],"fiscalperiod":fact["fiscalperiod"],
                     "actual_reporting_period":fact["reportperiod"].isoformat(),
                     "dimension":fact["dimension"],"provider_filing_day":v["filing"].isoformat() if v["filing"] else None,
                     "prepared_lastupdated_day":fact["lastupdated"].isoformat() if fact.get("lastupdated") else None,
                     "selection_model_clock":bound_clock.isoformat() if bound_clock else None,
                     "clock_by_cutoff":bound_clock<=cutoff if bound_clock else None,
                     "provider_native_binding_state":v["state"],
                     "revenueusd_decimal":str(value) if value is not None else None,
                     "quality_enum":v["quality"].get("revenueusd"),
                     "quality_domain":v["quality"].get("domain__revenueusd"),
                     "reporting_currency_snapshot":v["currency"],
                     "actual_published_at":None,"actual_available_at":None,"actual_2017_project_ingest":None})
    return sorted(seen,key=lambda x:x["physical_ordinal"])


def blocked_probe(provider,supply,plan,sid,model_pair,known,notices):
    cooked=[]
    timeline=[]
    for dto,model,input_expected in zip(provider.rank_pair(NODE,LAG,sid),model_pair,known[sid],strict=True):
        assert model["status"]==input_expected["status"] and model["reportperiod"]==input_expected["reportperiod"]
        if input_expected["input"] is None:
            assert dto["cell"] is None
        else:
            before=input_expected["input"]; after=model["input"]
            for field in ("state","reason","cutoff","selection_clock","source_parts","version_ordinals","notice_locators"):
                assert after[field]==before[field], (sid,field)
        node=dto["node"]
        rp=dto["carrier"]
        cell=dto["cell"]
        versions=version_evidence(provider,plan,node,sid,rp) if rp else []
        cutoff=provider.c.h.aware(provider.roster.nodes[node]["node"]["asof_at"])
        possible_periods=[p.isoformat() for p in provider.possible_periods(node,sid)]
        own_notices=[]
        if cell is None:
            cooked.append(None)
        elif cell["reason"]=="DEPENDENT_NONRELIANCE_SCOPE_REVIEW":
            ref=cell["notice_locators"]
            assert ref and set(ref)<=notices.keys()
            for r in provider.scope_notices[sid]:
                if r["locator"] in ref:
                    assert datetime.fromisoformat(r["available_at"])<=cutoff
                    csv_record=notices[r["locator"]]
                    assert str(csv_record["source_fields"]["permaticker"])==sid.split(":")[-1]
                    assert csv_record["source_fields"]["affected_periods"]=="UNKNOWN_REQUIRES_ORIGINAL_SCOPE"
                    assert csv_record["source_fields"]["affected_concepts"]=="UNKNOWN_DO_NOT_AUTOMATICALLY_FREEZE_ALL_CONCEPTS_FOREVER"
                    own_notices.append({"locator":r["locator"],"filing_day":r["filing_day"].isoformat(),
                                        "modeled_available_at":r["available_at"],**csv_record})
            assert {n["locator"] for n in own_notices}==set(ref)
            chosen=[r for r in versions if r["physical_ordinal"] in cell["version_ordinals"]]
            assert chosen and all(r["native_id_decoded"]==sid and r["clock_by_cutoff"] for r in chosen)
            latest_notice=max(x["filing_day"] for x in own_notices)
            available_newer=[r for r in versions if r["provider_filing_day"] and
                              r["provider_filing_day"]>=latest_notice and r["clock_by_cutoff"]]
            assert not available_newer
            # Explicit numerical sensitivity only: omit generic non-reliance notices in a
            # separate, ephemeral call to the unchanged selector. No screened value is adopted.
            without_notice=provider.c.h.visible_input(provider.c.d60,provider.c.d51.select_with_clearance,
                    provider.rows[sid][rp],provider.roster.nodes[node]["node"],"revenueusd",(),())
            assert without_notice["state"]=="VALID" and without_notice["version_ordinals"]==cell["version_ordinals"]
            alternate=dict(cell, state=without_notice["state"], value=without_notice["value"],
                           reason=without_notice["reason"],selection_clock=without_notice["selection_clock"])
            assert all(v["revenueusd_decimal"]==str(alternate["value"]) for v in chosen)
            row,_=supply._candidate(node,sid,rp,dto["status"],{"revenueusd":alternate})
            cooked.append(row)
        else:
            dto_row,_=supply._candidate(node,sid,rp,dto["status"],{"revenueusd":cell})
            cooked.append(dto_row)
        timeline.append({"node":node, "cutoff":cutoff.isoformat(),"carrier":rp.isoformat() if rp else None,
                         "possible_prepared_report_dates":possible_periods,
                         "visible_versions_at_requested_carrier_in_frozen_tapes":versions,
                         "active_notices":own_notices,"selected":model})
    if sid in MAIN:
        cells = supply.math.k.rank_cohort({sid:cooked[0]},{sid:cooked[1]},[sid])[sid]
        assert cells["state"]=="FINITE_RANK_INPUT"
        return timeline,cells,cooked
    assert len(cooked)==2 and all(row is None for row in cooked)
    return timeline,None,cooked


def strict_frozen(d88_members):
    part=frozen.read(frozen.verify(d88_members["run_v1/strict_same_provider_201801.json"]))
    result,=[r for r in part["rows"] if r["security_id"]==TARGET and r["source_id"]==MEAN]
    assert result["value_status"]=="HELD" and result["raw_value"] is None
    assert result["actual_published_at"] is result["actual_available_at"] is None
    return {k:result[k] for k in ("origin","security_id","source_id","period_id","value_status","reason","raw_value")}


def run():
    highest,counts,financial_pin,prior_review=collection()
    receipt=frozen.tracked(D88/"delivery_manifest.json")
    d88_members=receipt["members"]
    known,official=sample_trace(d88_members)
    for sid in CASES:
        assert official[sid]["primary"]=="UNRESOLVED" and official[sid]["rank"] is None
    plan=prior.obj(receipt["exact_readset"])
    cfg=prior.obj(receipt["adopted_configuration"])
    d83,d87=prior.obj(cfg["frozen_pins"]["D83_producer"]),prior.obj(receipt["D87_producer"])
    target_plan=prior.obj(cfg["frozen_pins"]["target_plan"])
    roster_path=frozen.verify(d88_members["run_v1/premath_rosters.npz"])
    snapshot=prior.obj(d88_members["run_v1/premath_snapshot.json"])
    nodes={r["node"]["key"]:(i,r) for i,r in enumerate(snapshot["node_order"]) if r["node"]["key"] in (NODE,LAG)}
    assert set(nodes)=={NODE,LAG}
    with np.load(roster_path,allow_pickle=False) as archive:
        axis=archive["native"]
        assert len(axis)==len(set(axis))==21052
        master_line=archive["master_line"]
        assert all(archive["state"][nodes[NODE][0],int(np.flatnonzero(axis==prior.native(sid))[0])]==1 for sid in CASES)
    provider,supply,projection,alias_count=prior.narrow_provider(plan,target_plan,d87,d83,nodes,axis,master_line,{*CASES,TARGET})
    target_check=control_projection(provider,supply,known)
    scoped={sid:prior.projected_pair(provider,supply,NODE,sid) for sid in CASES}
    notice_loc={loc for pair,_ in scoped.values() for item in pair if item["input"]
                for loc in item["input"]["notice_locators"]}
    source_pin,=[r for r in plan["references"] if Path(r["path"]).name=="financial_nonreliance_notices.csv"]
    notices=source_notice_rows(frozen.verify(source_pin),notice_loc)
    assert len(notices)==2
    for key in (LANE/"wave11/audit_rank.py",LANE/"wave6/patch_history_node.py"):
        frozen.INPUTS[str(key)]=frozen.record(key)
    case_report={}
    hypothetical={}
    base_now,base_lag={},{}
    for sid,pair in known.items():
        if prior.score(pair) is None:
            continue
        for record,out in zip(pair,(base_now,base_lag),strict=True):
            cell=record["input"]
            row={"value":cell["value"],"status":"valid_native_fact",
                 "source_ref":{"parquet_physical_ordinal":cell["version_ordinals"],"cache_source_part_index":cell["source_parts"]},
                 "filing_date":None,"assumed_available_at":cell["selection_clock"],"quality_enum":None,"quality_domain":None}
            out[sid]=({"cells":{"revenueusd":row}},"VALID_CARRIER")
    rank_kernel=supply.math.k.rank_cohort
    original_ranks=rank_kernel(base_now,base_lag,base_now.keys())
    assert {s:r["rank"] for s,r in original_ranks.items()}=={s:r["rank"] for s,r in official.items() if r["rank"] is not None}
    assert original_ranks[TARGET]["rank"]==1561
    control_rank=original_ranks[TARGET]["rank"]
    master_path=frozen.verify(next(r for r in plan["references"] if Path(r["path"]).name=="security_master_native.csv"))
    master_by_id={sid:int(master_line[np.flatnonzero(axis==prior.native(sid))[0]]) for sid in CASES}
    master_records=frozen.selected_csv(master_path,set(master_by_id.values()),
                         ("security_id","ticker","name","cusips","figi","current_company_cik_candidate","firstadded","lastupdated"))
    for sid,(pair,actual) in scoped.items():
        assert actual["rank"] is None and actual["ratio"] is None and actual["state"]=="HELD"
        assert actual["reason"]==official[sid]["reason"]
        timeline,proxy,proxy_inputs=blocked_probe(provider,supply,plan,sid,pair,known,notices)
        case_report[sid]={"node":NODE,"ancestor_rank_weight":prior.WEIGHTS[NODE],"roster_eligibility":"ELIGIBLE",
            "binding":master_records[master_by_id[sid]],"source_master_line":master_by_id[sid],
            "frozen_fiscal_hold":official[sid]["reason"],"replayed_rank_kernel":actual,
            "prepared_rows_and_notice_scope":timeline,"strict_historical_intake_at_cutoff":None,
            "remaining_minimum":("Dated original notice with exact affected report period/concepts or valid corrected ARY filing, a certified version/content hash, explicit native+CUSIP and USD amount semantics, true public timestamp and project/provider intake by respective cutoff."
                                 if sid in MAIN else
                                 "Prove complete native annual coverage within the 6–17 month carrier window on both sides, with valid dated selected report, version and source content hash, timely intake, or an explicit source-domain absence proof. A missing prepared row stays HELD."),
        }
        if proxy is not None:
            now,lag=proxy_inputs
            add=rank_kernel({**base_now,sid:now},{**base_lag,sid:lag},list(base_now)+[sid])
            shift=add[TARGET]["rank"]-control_rank
            assert shift in (0,1)
            hypothetical[sid]={"original_arithmetic_with_scope_gate_removed_for_this_case":proxy,
                "target_rank_before":control_rank,"target_rank_after_unadmitted_input":add[TARGET]["rank"],
                "sample_rank_after_if_admitted":add[sid]["rank"],"target_weighted_shift_exact":str(Fraction(shift,3)),
                "scope":"Explicitly remove unresolved generic notice at the one affected projection only. Numerator/denominator are actual prepared values; no release or assertion of correctness under the notice."}
    return {
        "status":"PASS_THREE_ACTUAL_KERNEL_HOLD_READBACKS_NO_STRICT_RECOVERY",
        "scope":{"selected_nodes":[NODE,LAG],"two_predeclared_max_weight_notice_cases":list(MAIN),
                 "added_no_carrier_control":NO_CARRIER,"metadata_pointer_scope":"D88 pinned preparation and prior acceptance only.",
                 "notice_source_pin":source_pin,"selected_native_ids_including_target":len(CASES)+1,"alias_labels":alias_count,
                 "parts_checked":len(projection),"prepared_rows_materialized":len(provider.ordinal_part)},
        "financial_gap_census":counts,"prior_eligible_unknown_source":financial_pin,
        "projection":projection,"target_control_matching_frozen":target_check,
        "target_original_eligible_rank":control_rank,"strict":strict_frozen(d88_members),
        "case_replay":case_report,"hypothetical_sensitivity":hypothetical,"formal_revenue_values_recovered":0,
        "ranking_sensitive_keys_remaining":sum(row["sensitive"] for row in counts.values()),
        "separate_qualification_gap_count_unchanged":prior_review["threshold_worklist_keys"],
        "frozen_inputs":list(frozen.INPUTS.values()),
    }


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--verify",action="store_true")
    opts=parser.parse_args()
    report=run()
    out=HERE/"financial_replay.json"
    if opts.verify:
        assert frozen.read(out)==report
    else:
        frozen.save(out,report)
    print(f"PASS {len(report['case_replay'])} eligible holds, "
          f"{len(report['hypothetical_sensitivity'])} original-kernel conditional numeric probes, "
          f"{report['ranking_sensitive_keys_remaining']} unresolved sensitive keys, strict recovery 0")
