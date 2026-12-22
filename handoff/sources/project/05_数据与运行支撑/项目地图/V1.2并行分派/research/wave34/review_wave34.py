"""Reopen the exact moderator-ranked Wave34 seats and attach bounded public evidence."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile

import numpy as np


HERE = Path(__file__).resolve().parent
W33 = HERE.parent/"wave33"
SCOPE = HERE/"MODERATOR_SCOPE.json"
SCOPE_SHA = "6044d07cc23ba91948b81c52b935fe18778c9f067fa75827e4c3fc33b3c1464c"
W33_SHA = "7d9ee2cd04883cbd94fc8ec558ff02649be52eec24baa192eded69d913e22901"
SPEC = spec_from_file_location("wave33_readonly",W33/"review.py")
BASE = module_from_spec(SPEC)
SPEC.loader.exec_module(BASE)


def scope_and_seats(paths):
    assert BASE.sha(SCOPE)==SCOPE_SHA and BASE.sha(W33/"review.py")==W33_SHA
    scope = BASE.read(SCOPE)
    for path,sha in scope["input_sha256"].items():
        assert BASE.sha(BASE.PROJECT/path)==sha,path
    old = BASE.read(BASE.PREVIOUS/"public_evidence.json")
    prior = BASE.read(W33/"identity_final.json")
    excluded = {row["native"] for row in old["cases"]} | set(map(int,old["held_negative"]))
    prior_ids = [row["security_id"] for row in prior["cases"]]
    assert scope["original_exclusions"]==sorted(excluded) and scope["prior_wave33_ids"]==prior_ids
    rows = BASE.rows(BASE.PREVIOUS/"unknown_seat_days.csv")
    by_key = defaultdict(list)
    for line, entry in rows.items():
        by_key[entry["security_id"]].append((line,entry))
    ranked = []
    for line, entry in BASE.rows(BASE.PREVIOUS/"unknown_by_security.csv").items():
        key = entry["security_id"]
        linked = by_key[key]
        if (BASE.native(key) not in excluded and entry["c136_reason"]==BASE.REASON
            and entry["candidate_state"]=="PENDING_EVIDENCE" and not entry["research_candidate_dates"]
            and {r["vendor_venue"] for _,r in linked}=={"NASDAQ"}):
            assert len(linked)==int(entry["seat_days"])
            assert [r["date"] for _,r in linked]==entry["unknown_dates"].split()
            ranked.append((line,entry))
    ranked.sort(key=lambda pair:(-int(pair[1]["seat_days"]),BASE.native(pair[1]["security_id"])))
    assert [x["security_id"] for _,x in ranked[:20]]==prior_ids
    assert len(scope["scope"])==20 and [x["security_id"] for x in scope["scope"]]==[
        x["security_id"] for _,x in ranked[20:40]]
    assert scope["next_unselected_security_id"]==ranked[40][1]["security_id"]=="SHARADAR:156239"
    assert set(prior_ids).isdisjoint(x["security_id"] for x in scope["scope"])
    with np.load(paths["c136_array"],allow_pickle=False) as f:
        c136 = {k:f[k] for k in ("native","date","state","reason",*BASE.LOCATORS)}
    with np.load(paths["reference_mask"],allow_pickle=False) as f:
        ref = {k:f[k] for k in ("native","dates","state")}
    assert np.array_equal(c136["native"],ref["native"]) and len(ref["native"])==21052
    dates = {day:i for i,day in enumerate(ref["dates"])}
    policy = BASE.read(paths["c136_index"])["reason_codes_by_decision_date"]
    tables = {key:BASE.rows(paths[name]) for key,name in BASE.LOCATORS.items()}
    output = []
    pair_ref = BASE.read(BASE.PREVIOUS/"reconciliation.json")["inputs"]["paired_historical_events.csv"]
    pair_path = BASE.PROJECT/pair_ref["path"]
    assert BASE.sha(pair_path)==pair_ref["sha256"]
    paired_events = BASE.rows(pair_path)
    for rank, (locked,(summary_line,summary)) in enumerate(zip(scope["scope"],ranked[20:40],strict=True),21):
        security = locked["security_id"]
        assert locked["rank_after_original_exclusions"]==rank
        assert summary["snapshot_ticker"]==locked["snapshot_ticker"]
        links = []
        for target,(line,r) in zip(locked["links"],by_key[security],strict=True):
            assert target["source_line"]==line and target["date"]==r["date"] and target["qualification_clock"]==r["qualification_clock"]
            i,j = int(r["c136_row"]),int(r["c136_column"])
            day, code = r["date"],int(r["c136_reason_code"])
            assert (target["c136_row"],target["c136_column"])==(i,j)
            assert c136["date"][i]==day and int(c136["native"][j])==BASE.native(security)
            assert c136["state"][i,j]==ref["state"][dates[day],j]==2 and r["frozen_state"]=="UNKNOWN"
            assert r["c136_reason"]==BASE.REASON and code==int(c136["reason"][i,j])==int(policy[day][BASE.REASON])
            assert r["candidate"]=="PENDING_EVIDENCE"
            assert datetime.fromisoformat(r["qualification_clock"]).isoformat()==f"{day}T20:00:00+00:00"
            ptr = {key:int(r[key]) for key in BASE.LOCATORS}
            for key, idx in ptr.items():
                assert idx==int(c136[key][j] if key=="master_line" else c136[key][i,j])
                linked = tables[key].get(idx)
                if linked is not None:
                    assert BASE.native(linked.get("security_id") or linked["permaticker"])==BASE.native(security)
            ex = tables["exchange_line"][ptr["exchange_line"]]
            assert ex["exchange"]==r["vendor_venue"]=="NASDAQ"
            assert ex["start_date"]<=day<=(ex["end_date_inclusive"] or "9999-12-31")
            links.append({**target,"cross26_reference_row":dates[day],"original_reason_code":code,**ptr})
        master=tables["master_line"][links[0]["master_line"]]
        assert len(links)==16 and master["ticker"]==locked["snapshot_ticker"]
        life=tables["life_line"][links[0]["life_line"]]
        pairs=[{"source_line":n,**item} for n,item in paired_events.items()
               if item["ticker"]==master["ticker"] and item["event_family"]=="tickerchange"]
        output.append({
            "rank_after_original_exclusions":rank,"security_id":security,
            "frozen_ticker":master["ticker"],"frozen_type":master["category"],"frozen_reason":BASE.REASON,
            "frozen_state":"UNKNOWN","seat_days":len(links),"wave29_summary_csv_line":summary_line,
            "vendor_cusip_candidates":master["cusips"].split(),
            "current_cik_locator_only":master["current_company_cik_candidate"],
            "vendor_life_reconstruction":{k:life[k] for k in ("listed_dates","first_price_date","common_unit_separation_dates","prior_unit_tickers")},
            "vendor_ticker_change_source_sha256":pair_ref["sha256"],"vendor_ticker_changes":pairs,"links":links})
    assert sum(c["seat_days"] for c in output)==scope["seat_days"]==320
    return scope,output


def screen_observation(case, *, security_id, symbol, cusip, listing, asset_class, cutoff):
    """Check an observation against this sealed research case without admitting it."""
    identity=case["identity"]
    if security_id!=case["security_id"]:
        return "WRONG_PERMANENT_SECURITY"
    cutoffs={datetime.fromisoformat(row["qualification_clock"]) for row in case["links"]}
    if datetime.fromisoformat(cutoff) not in cutoffs:
        return "OUTSIDE_LOCKED_CUTS"
    if listing!=identity["historical_venue"]:
        return "WRONG_LISTING_FOR_TRADED_CLASS"
    if (symbol,cusip,asset_class)!=(identity["historical_symbol"],identity["cusip"]["candidate"],identity["finding"]):
        return "WRONG_TRADED_CLASS_OR_IDENTIFIER"
    return "RESEARCH_CANDIDATE_ONLY_HISTORICAL_INTAKE_UNPROVEN"


def attach(cases, sec_path):
    input_path = HERE/"public_evidence.json"
    evidence = BASE.read(input_path)
    assert set(evidence["cases"])=={x["security_id"] for x in cases}
    assert datetime.fromisoformat(evidence["analyst_sealed_at"])<=datetime.now(timezone.utc)
    receipt = BASE.read(HERE/"public_receipts.json")+BASE.read(HERE/"public_receipts_retry.json")
    artifact_pins = {}
    for record in receipt:
        p = (HERE/record["file"]).resolve()
        assert p.parent==HERE/"public" and p.stat().st_size==record["bytes"] and record["http_status"]==200
        assert BASE.sha(p)==record["sha256"]
        assert datetime.fromisoformat(record["received_at"])<=datetime.fromisoformat(evidence["analyst_sealed_at"])
        artifact_pins[record["file"]]=record
    # The contemporaneous rollout schedule already accepted in Wave33 confirms symbols only.
    roll = W33/"public/nasdaq_2016_symbols.pdf"
    roll_sha = BASE.read(W33/"identity_final.json")["public_file_pins"][roll.name]["sha256"]
    assert BASE.sha(roll)==roll_sha
    schedule = subprocess.run(["pdftotext","-layout",str(roll),"-"],text=True,capture_output=True,check=True).stdout
    symbols=defaultdict(list)
    for i,line in enumerate(schedule.splitlines(),1):
        match=re.fullmatch(r"\s*(\d+/\d+/2016)\s+Tranche\s+(\d+)\s+([A-Z]+)\s*",line)
        if match:
            date,tranche,symbol=match.groups()
            symbols[symbol].append({"source_text_line":i,"operation_effective_date":date,"tranche":int(tranche)})
    with ZipFile(sec_path) as archive:
        for case in cases:
            review=evidence["cases"][case["security_id"]]
            assert review["sources"] and review["needs"] and review["counter_evidence"]
            cutoff={l["date"]:datetime.fromisoformat(l["qualification_clock"]) for l in case["links"]}
            old_cusip=review["cusip"]["candidate"]
            if old_cusip:
                assert BASE.cusip_valid(old_cusip) and old_cusip in case["vendor_cusip_candidates"]
            if review["finding"]=="UNRESOLVED_FROZEN_CLASS":
                assert old_cusip is None
            checks=[]
            for source in review["sources"]:
                row=dict(source)
                file=source.get("local_file")
                row["public_body_sha256"]=None
                if file:
                    pin=artifact_pins[file]
                    assert pin["url"]==source["url"].split("#",1)[0]
                    row["public_body_sha256"]=pin["sha256"]
                    row["current_body_received_at"]=pin["received_at"]
                if "accession" in source:
                    metadata=BASE.sec_entry(archive,source.get("cik",case["current_cik_locator_only"]),source["accession"])
                    time=metadata["sec_accepted_at"]
                    dates=[d for d, at in cutoff.items() if time and datetime.fromisoformat(time)<=at]
                    row["sec_metadata"]=metadata
                    row["days_after_acceptance_only"]=dates
                    row["clock_status"]=(
                        "before_all_cuts" if len(dates)==16 else "straddles_cuts" if dates
                        else "after_all_cuts" if time else "acceptance_unverified")
                    if source.get("role")=="later":
                        assert not dates,source
                checks.append(row)
            case["identity"]={
                **review,"sources":checks,"march_nasdaq_operation_symbol_rows":symbols.get(review["historical_symbol"],[]),
                "historical_project_received_at":None,"historical_provider_available_at":None,
                "formal_qualification_change":None,
            }
            for seat in case["links"]:
                seat["receipt_check"]=screen_observation(
                    case,security_id=case["security_id"],symbol=review["historical_symbol"],cusip=old_cusip,
                    listing=review["historical_venue"],asset_class=review["finding"],cutoff=seat["qualification_clock"])
    return {"public_body_pins":artifact_pins,"nasdaq_rollout_corroboration_sha256":roll_sha,
            "public_evidence_sha256":BASE.sha(input_path),"research_finding_counts":dict(Counter(c["identity"]["finding"] for c in cases)),
            "analyst_notes_sealed_at":evidence["analyst_sealed_at"]}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",required=True)
    p.add_argument("--scope-only",action="store_true")
    a=p.parse_args()
    path=(HERE/a.output).resolve()
    assert path.parent==HERE and not path.exists()
    original, sec=BASE.verified_input_paths()
    scope,cases=scope_and_seats(original)
    result={
        "moderator_scope_sha256":SCOPE_SHA,"first_rank":21,"last_rank":40,
        "next_unselected_security_id":scope["next_unselected_security_id"],"cases":cases,
        "seat_days":320,"frozen_eligibility_changes":0,"historical_project_intake_confirmed":0,
        "original_freeze_input_sha256":{str(v.relative_to(BASE.PROJECT)):BASE.sha(v) for v in original.values()},
        "prior_and_source_anchors":scope["input_sha256"],
        "pinned_wave33_verifier_sha256":W33_SHA,
    }
    if not a.scope_only:
        result.update(attach(cases,sec))
    path.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print("Ranks 21–40, 20 IDs / 320 frozen UNKNOWN seats; next SHARADAR:156239.")


if __name__=="__main__":
    main()
