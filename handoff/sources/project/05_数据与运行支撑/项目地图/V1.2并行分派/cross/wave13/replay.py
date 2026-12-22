"""Reproduce the two weighted HISTORY2 cutoffs from fixed SEC and D88 paths."""
import argparse
from datetime import datetime
from fractions import Fraction
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
from xml.etree import ElementTree

HERE=Path(__file__).resolve().parent
LANE=HERE.parent
spec=spec_from_file_location("wave12_prior",LANE/"wave12/prioritize.py")
w12=module_from_spec(spec)
spec.loader.exec_module(w12)
w10,w7,frozen=w12.w10,w12.w7,w12.frozen
RAW=HERE/"raw"
PIN=HERE/"frozen_inputs.json"
TARGET="SHARADAR:109765"
NODES=("HISTORY:201701","HISTORY:201601")
WEIGHTS={"HISTORY:201701":5,"HISTORY:201601":4}
CASES={
 "SHARADAR:189117":("holi","HOLLYSYS AUTOMATION TECHNOLO","HOLI","G45667105","SHS","DIRECT_ORDINARY"),
 "SHARADAR:189383":("yandex","YANDEX N V","YNDX","N97284108","SHS CLASS A","DIRECT_CLASS_A_ORDINARY"),
 "SHARADAR:189711":("silc","SILICOM LTD","SILC","M84116108","ORD","DIRECT_ORDINARY"),
 "SHARADAR:190868":("bidu","BAIDU INC","BIDU","056752108","SPON ADR REP A","AMERICAN_DEPOSITARY_SHARE"),
}
ROLE_PATTERNS={
 "holi":(r"Ordinary Shares, \$0\.001 par value per share The NASDAQ Global Select Market",
           r"Nasdaq Global Select Market under the symbol .HOLI"),
 "yandex":(r"Class A Ordinary Shares NASDAQ Global Select Market",
            r"NASDAQ Global Select Market, under the symbol .YNDX"),
 "silc":(r"Ordinary Shares, NIS 0\.01 nominal value per share NASDAQ GLOBAL SELECT MARKET",
          r"Global Select Market since January 2, 2014 under the ticker symbol .SILC"),
 "bidu":(r"ten American depositary shares representing one Class A ordinary share",
          r"Not for trading, but only in connection with the listing on The NASDAQ Global Select Market of American depositary shares",
          r"under the symbol .BIDU"),
}


def read(path):
    return json.loads(path.read_text())


def preceding(wave,name):
    receipts=read(LANE/wave/"RESULT.json")
    pin,=[item for item in receipts["deliverables"] if Path(item["path"]).name==name]
    return frozen.verify(pin)


def build_pins():
    paths = {HERE/"sec_manifest.json",HERE/"sec_receipt.json",HERE/"intake_frozen_index.json"}
    paths |= {RAW/name for name in read(HERE/"sec_manifest.json")}
    paths |= {preceding("wave12","cross_node_replay.json"), preceding("wave11","unknown_keys.json"),
              preceding("wave11","eligible_financial_unknown.json"), preceding("wave8","historical_class_clock.json")}
    for w in ("wave8","wave11","wave12"):
        paths.add(LANE/w/"RESULT.json")
    prev8=read(preceding("wave8","historical_class_clock.json"))
    bidu=prev8["cases"]["BIDU"]["issuer_sources"]["annual"]["body"]
    assert bidu["url"].endswith("/d45315d20f.htm")
    paths |= {LANE/"wave8"/"raw"/name for name in ("bidu_annual.htm","q3_13f.xml","q3_13f_index.htm")}
    d88, arithmetic=w12.arithmetic_sources()
    w12.ranks_source(d88)
    paths |= {Path(path) for path in frozen.INPUTS}
    paths |= {LANE/w/name for w,name in (
        ("wave12","prioritize.py"),("wave10","replay.py"),("wave9","audit_intake.py"),("wave8","replay.py"),
        ("wave7","replay_history_201701.py"),("wave6","patch_history_node.py"))}
    paths |= {frozen.BOARD/"research/real_handoff.py",
              frozen.BOARD.parent/"V1.2_P1共用测试包_1.0.0/verify.py",HERE/"replay.py"}
    with PIN.open("x") as handle:
        handle.write(json.dumps({"inputs":[frozen.record(p) for p in sorted(paths)],
                                 "scope":"Frozen paths and SHA-256 only. No live directory search in the replay."},indent=2,ensure_ascii=False)+"\n")
    print(f"PASS frozen replay manifest: {len(paths)} immutable input paths and SHA-256")


def filing_clock_from_index(path):
    text=w7.text_for(path)
    accession,iso_day,accepted=re.search(
        r"SEC Accession No\. (\S+) Filing Date (\d{4}-\d{2}-\d{2}) Accepted (\d{4}-\d{2}-\d{2} \d\d:\d\d:\d\d)",text).groups()
    actual=w7.utc(datetime.fromisoformat(accepted).replace(tzinfo=w7.NY))
    return {"accessionNumber":accession,"filingDate":iso_day,"acceptanceDateTime":actual}


def holder_evidence(path,index_path,receipt,phase,cutoffs,expected_size,year):
    clock=filing_clock_from_index(index_path)
    text=w7.text_for(index_path)
    assert f"Period of Report {year}-09-30" in text
    assert f"INFORMATION TABLE {expected_size}" in text and path.stat().st_size==expected_size
    by_cusip={case[3]:sid for sid,case in CASES.items()}
    records={}
    position=0
    for _,tile in ElementTree.iterparse(path,events=("end",)):
        if not tile.tag.endswith("}infoTable"):
            continue
        position+=1
        cusip=tile.findtext("{*}cusip")
        if cusip in by_cusip and not tile.findtext("{*}putCall"):
            sid=by_cusip[cusip]
            title=tile.findtext("{*}titleOfClass")
            name=tile.findtext("{*}nameOfIssuer")
            assert (name,title)==(CASES[sid][1],CASES[sid][4])
            qty=tile.findtext("{*}shrsOrPrnAmt/{*}sshPrnamt")
            records.setdefault(sid,[]).append({"one_based_infoTable_ordinal":position,"nameOfIssuer":name,
                                               "titleOfClass":title,"cusip":cusip,"share_count":qty})
        tile.clear()
    assert set(records)==set(CASES) and position>10000
    return {"record":clock,"published_test":w10.verify_public_clock(phase,path.name,receipt,clock,cutoffs),
            "holder_rows":records,"xml_path":str(path),"index_path":str(index_path),"elements":position}


def source_locators(path,patterns):
    normalized=w7.text_for(path)
    found=[]
    for pattern in patterns:
        m=re.search(pattern,normalized,re.I)
        assert m,(path,pattern)
        found.append({"regex":pattern,"normalized_character_offset":m.start(),
                      "normalized_end_character_exclusive":m.end()})
    return found


def check_rank(case_points,original_rank, review_source):
    d88, arithmetic=w12.arithmetic_sources()
    baselines,original,_,strict=w12.ranks_source(d88)
    additions={n:{sid:case_points[(n,sid)]["pair"] for sid in CASES if CASES[sid][5].startswith("DIRECT")}
               for n in NODES}
    before={}
    after={}
    for node in w12.RANK_NODES:
        baseline=w12.apply_rank(arithmetic,baselines[node],{})
        assert {sid:r["rank"] for sid,r in baseline.items()}==original[node]
        before[node]=baseline[TARGET]["rank"]
        edited=w12.apply_rank(arithmetic,baselines[node],additions.get(node,{}))
        after[node]=edited[TARGET]["rank"]
        assert after[node]-before[node]==len(additions.get(node,{}))
    assert before==original_rank and list(before.values())==[1561,1554,233,1561,1600]
    before_output=arithmetic.weighted_rank([{TARGET:{"rank":before[n]}} for n in w12.RANK_NODES],TARGET,"VALID_CARRIER")
    after_output=arithmetic.weighted_rank([{TARGET:{"rank":after[n]}} for n in w12.RANK_NODES],TARGET,"VALID_CARRIER")
    assert before_output==(Fraction("19442/15"),"FINITE",None)
    assert after_output[0]-before_output[0]==Fraction(9,5)
    base_max=Fraction(review_source["original_outer_band_fixed_target_conditional_base"]["max_from_qualification_unknown_exact"])
    assert base_max==Fraction("7161/5")
    return {"frozen_ranks":before,"public_category_only_counterfactual_ranks":after,
            "counterfactual_eligible_three_ordinary_only":{n:sorted(additions[n]) for n in NODES},
            "public_ads_excluded_in_both_nodes":"SHARADAR:190868",
            "weighted_before":str(before_output[0]),"weighted_after_public_only_scenario":str(after_output[0]),
            "increase":str(after_output[0]-before_output[0]),
            "outer_bound_if_adopting_only_public_scenario": [str(after_output[0]),str(base_max-Fraction(9,15))],
            "financial_uncertainty_not_in_bound":True,"strict":{k:strict[k] for k in ("value_status","reason","raw_value")}}


def replay():
    pins=read(PIN)
    for item in pins["inputs"]:
        frozen.verify(item)
    previous=read(preceding("wave12","cross_node_replay.json"))
    old8=read(preceding("wave8","historical_class_clock.json"))
    raw11=read(preceding("wave11","unknown_keys.json"))
    points={(r["node"],r["native"]):r for r in raw11 if r["node"] in NODES and r["native"] in CASES}
    assert len(points)==8 and all(r["threshold_class"]=="FINITE_RANKS_BEFORE_TARGET" for r in points.values())
    eligible_source=preceding("wave11","eligible_financial_unknown.json")
    eligible=read(eligible_source)
    sensitive=sum(not row["nonpositive_exactly_observable_at_frozen_cell"] for row in eligible)
    assert (len(eligible),sensitive)==(1490,1324)
    d88_manifest=read(frozen.D88/"delivery_manifest.json")
    snapshot=read(frozen.verify(d88_manifest["members"]["run_v1/premath_snapshot.json"]))
    cutoffs={row["node"]["key"]:row["node"]["known_at_model"] for row in snapshot["node_order"] if row["node"]["key"] in NODES}
    assert cutoffs=={"HISTORY:201701":"2017-01-31T21:00:00+00:00","HISTORY:201601":"2016-01-29T21:00:00+00:00"}
    phase=w7.load_module("wave13_01",frozen.BOARD/"research/real_handoff.py")
    archives=read(HERE/"sec_receipt.json")
    manifest=read(HERE/"sec_manifest.json")
    assert set(archives)==set(manifest) and len(archives)==9
    for name,p in archives.items():
        actual=frozen.record(RAW/name)
        assert p["url"]==manifest[name] and p["sha256"]==actual["sha256"] and p["bytes"]==actual["bytes"] and p["status"]==200
    old=holder_evidence(RAW/"ms2015q3_holdings.xml",RAW/"ms2015q3_index.htm",
                        archives["ms2015q3_holdings.xml"],phase,cutoffs,13873174,2015)
    previous_holder=old8["source_table"]["xml"]
    old_holder_path=LANE/"wave8/raw/q3_13f.xml"
    assert frozen.record(old_holder_path)["sha256"]==previous_holder["sha256"]
    new=holder_evidence(old_holder_path,LANE/"wave8/raw/q3_13f_index.htm",previous_holder,phase,cutoffs,14143422,2016)
    assert old["record"]["accessionNumber"]=="0000895421-15-000400"
    assert new["record"]["accessionNumber"]=="0000895421-16-000768"
    assert new["published_test"]["outcomes"]["HISTORY:201601"]["historical_research"]=="EVIDENCE_UNAVAILABLE"
    file_index=read(HERE/"intake_frozen_index.json")
    assert file_index["files_with_identity_and_parsable_intake_fields"]==0
    results=[]
    for node in NODES:
        holder=old if node=="HISTORY:201601" else new
        assert holder["published_test"]["outcomes"][node]["historical_research"]!="EVIDENCE_UNAVAILABLE"
        assert holder["published_test"]["outcomes"][node]["replay"]=="EVIDENCE_UNAVAILABLE"
        for sid,(label,issuer,symbol,cusip,role,actual_class) in CASES.items():
            row=previous["cases"][sid]["examples_by_node"][node]
            filing=row["issuer_archival_index"]
            reference=filing["filing_body_locator"]
            if (node,label)==("HISTORY:201701","bidu"):
                source=LANE/"wave8/raw/bidu_annual.htm"
                receipt=old8["cases"]["BIDU"]["issuer_sources"]["annual"]["body"]
            else:
                source=RAW/f"{label}_{node.split(':')[1]}.htm"
                receipt=archives[source.name]
            assert receipt["url"]==reference and receipt["sha256"]==frozen.record(source)["sha256"]
            locators=source_locators(source,ROLE_PATTERNS[label])
            cut=w10.verify_public_clock(phase,source.name,receipt,filing,cutoffs)
            assert cut["outcomes"][node]=={"historical_research":source.name,"replay":"EVIDENCE_UNAVAILABLE"}
            report={"node":node,"native":sid,"issuer_cik":previous["cases"][sid]["cik"],"historical_symbol":symbol,
                    "reported_name_at_historical_cutoff":issuer,"cusip":cusip,"share_class":actual_class,
                    "exchange":"NASDAQ Global Select Market","frozen_source_qualification":row["qualification_reason"],
                    "issuer_filing":{key:filing[key] for key in ("accessionNumber","filingDate","acceptanceDateTime","reportDate","primaryDocument")},
                    "raw_body_path":str(source),"raw_body_sha256":receipt["sha256"],"raw_body_url":reference,
                    "location_encoding":"HTMLParser.handle_data text joined with spaces; unicode whitespace normalized",
                    "class_and_venue_locators":locators,"holder_13f_original_index":holder["index_path"],
                    "holder_13f_accession":holder["record"]["accessionNumber"],"holder_13f_exact_cusip_witnesses":holder["holder_rows"][sid],
                    "issuer_real_01_clock":cut,"holder_real_01_clock_at_node":holder["published_test"]["outcomes"][node],
                    "public_qualification_candidate":"EXCLUDED_ADS" if actual_class=="AMERICAN_DEPOSITARY_SHARE" else "QUALIFYING_ORDINARY_SHARE",
                    "present_day_recording_is_only_later_archive":True,"historical_project_ingested_at":None,
                    "strict_qualification":"HELD","frozen_predecessor_ratio":row["ratio"],"target_ratio":row["fixed_threshold"]}
            results.append(report)
    assert len(results)==8
    assert {v["issuer_filing"]["accessionNumber"] for v in results}=={
        previous["cases"][sid]["examples_by_node"][n]["issuer_archival_index"]["accessionNumber"]
        for sid in CASES for n in NODES}
    ranked=check_rank(points,previous["rank_replay"]["frozen_rank_by_node"],previous)
    return {"status":"PASS_8_DATED_CLASS_AND_LISTING_ROWS_STRICT_HELD","node_cutoffs":cutoffs,
            "eight_case_results":results,"dated_holder_sources":[old,new],
            "frozen_intake_observation":{"pin":frozen.record(HERE/"intake_frozen_index.json"),
               "observed_metadata_files":len(file_index["file_index"]),"files_joining_identity_and_intake":0,
               "method":"Use frozen readback only. New/changed metadata are examined by scan_intake.py --delta independently."},
            "rank_sensitivity":ranked,
            "eligible_financial_gap_persisted":{"original_path":str(eligible_source),"sha256":frozen.record(eligible_source)["sha256"],
                 "all_existing_gaps":len(eligible),"impact_sensitive":sensitive},
            "strict_qualification_changes":0,"formal_keys":0,
            "cutoff_basis":"SEC AcceptanceDateTime is a real public filing clock. The conservative bound is filing date end ET or later SEC acceptance. Replay uses actual 2026 archive receipt and makes no claim about first public minute or historical project intake."}


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    modes=parser.add_mutually_exclusive_group()
    modes.add_argument("--pin",action="store_true")
    modes.add_argument("--verify",action="store_true")
    args=parser.parse_args()
    if args.pin:
        build_pins()
    else:
        report=replay()
        path=HERE/"class_and_rank_frozen.json"
        if args.verify:
            assert frozen.read(path)==report
        else:
            frozen.save(path,report)
        print("PASS 8 issuer/holder joins with both actual 01 clocks, 6 ordinary/2 ADS, "
              "strict intake 0, ranking +9/5 public-only")
