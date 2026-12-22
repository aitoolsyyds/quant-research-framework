"""Group the frozen wave11 threshold keys and replay six dated cross-node cases."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, time
from decimal import Decimal
from fractions import Fraction
import gzip
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import io
import json
import re
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile

import numpy as np

HERE = Path(__file__).resolve().parent
LANE = HERE.parent
spec = spec_from_file_location("wave10_archival_clock", LANE / "wave10/replay.py")
w10 = module_from_spec(spec)
spec.loader.exec_module(w10)
w9, w7, frozen = w10.w9, w10.w7, w10.frozen
RANK_NODES = tuple(f"HISTORY:{y}01" for y in range(2017,2012,-1))
WEIGHTS = dict(zip(RANK_NODES,(5,4,3,2,1),strict=True))
TARGET = "SHARADAR:109765"
MEAN = "OSAP:2026.10:MeanRankRevGrowth"
AHEAD = "FINITE_RANKS_BEFORE_TARGET"
OPEN = "UNRESOLVED_FINANCIAL_PAIR"
# Four maximum-weight rank cases, plus two prior independently classified ordinary-share controls.
# Labels refer to the filings around the historical window, never the current corporate name.
CASES = {
    "SHARADAR:189117":("Hollysys","0001357450","G45667105","HOLLYSYS AUTOMATION TECHNOLO","SHS"),
    "SHARADAR:189383":("Yandex","0001513845","N97284108","YANDEX N V","SHS CLASS A"),
    "SHARADAR:189711":("Silicom","0000916793","M84116108","SILICOM LTD","ORD"),
    "SHARADAR:190868":("Baidu","0001329099","056752108","BAIDU INC","SPON ADR REP A"),
    "SHARADAR:188895":("SINA","0001094005","G81477104","SINA CORP","ORD"),
    "SHARADAR:189623":("Check Point","0001015922","M22465104","CHECK POINT SOFTWARE TECH LT","ORD"),
}


def sidnum(sid):
    return int(sid.split(":")[1])


def previous(wave, filename):
    receipt = frozen.tracked(LANE / wave / "RESULT.json")
    pin, = [r for r in receipt["deliverables"] if Path(r["path"]).name == filename]
    path = frozen.verify(pin)
    return frozen.read(path), pin


def arithmetic_sources():
    d88 = frozen.tracked(frozen.D88 / "delivery_manifest.json")
    config = frozen.read(frozen.verify(d88["adopted_configuration"]))
    target_plan = frozen.read(frozen.verify(config["frozen_pins"]["target_plan"]))
    file = target_plan["code"]["predictors"]
    body = frozen.verify(file).read_bytes()
    d81 = w7.load_module("w12_frozen_d81", frozen.verify(target_plan["code"]["provider"]))
    # Load only the original pure rank functions. No call to a production runner.
    arithmetic = d81.pure_functions(
        body,file["path"],("rank_cohort","cell_value","refs","weighted_rank"),
        {"D":Decimal,"F":Fraction})
    return d88, arithmetic


def ranks_source(d88):
    members = d88["members"]
    ref = frozen.verify(members["run_v1/conditional_subpool_201801.reference.jsonl.gz"])
    raw = defaultdict(dict)
    for_node = defaultdict(dict)
    with gzip.open(ref,"rt") as tape:
        for line in tape:
            row = json.loads(line)
            if row["node"] in RANK_NODES and row["source_id"] == MEAN:
                if row["kind"] == "RANK_MEMBER_INPUT":
                    raw[row["node"]][row["security_id"]] = row["pair"]
                if row["kind"] == "RANK_MEMBER_PRIMARY" and row["rank"] is not None:
                    for_node[row["node"]][row["security_id"]] = row["rank"]
    snapshot = frozen.read(frozen.verify(members["run_v1/premath_snapshot.json"]))
    snap = {r["node"]["key"]:r["node"] for r in snapshot["node_order"] if r["node"]["key"] in RANK_NODES}
    strict_rows = frozen.read(frozen.verify(members["run_v1/strict_same_provider_201801.json"]))["rows"]
    strict, = (r for r in strict_rows if r["security_id"]==TARGET and r["source_id"]==MEAN)
    assert strict["value_status"] == "HELD" and strict["raw_value"] is None
    return {n:{sid:raw[n][sid] for sid in allowed} for n,allowed in for_node.items()}, for_node, snap, strict


def group_keys(worklist, unknown):
    work = defaultdict(list)
    for row in worklist:
        assert row["node"] in WEIGHTS and row["weight"] == WEIGHTS[row["node"]]
        assert row["threshold_class"] in (AHEAD,OPEN)
        work[row["native"]].append(row)
    jointly = []
    for sid, keys in work.items():
        assert len(keys) == len({r["node"] for r in keys})
        exact = sum(r["weight"] for r in keys if r["threshold_class"] == AHEAD)
        uncertain = sum(r["weight"] for r in keys if r["threshold_class"] == OPEN)
        jointly.append({"native":sid,"exact_predecessor_weight":exact,"additional_unresolved_weight":uncertain,
                        "max_weight":exact+uncertain,
                        "exact_finite_rank_increment_if_admitted_at_all_positive_nodes":str(Fraction(exact,15)),
                        "conservative_max_increment_if_admitted_at_all_retained_nodes":str(Fraction(exact+uncertain,15)),
                        "nodes":keys})
    jointly.sort(key=lambda r:(-r["exact_predecessor_weight"],-r["max_weight"],sidnum(r["native"])))
    pairs = {(r["node"],r["native"]) for r in worklist}
    assert len(pairs) == len(worklist) == 685 and len(jointly) == 285
    assert pairs == {(r["node"],r["native"]) for r in unknown if r["threshold_class"] in (AHEAD,OPEN)}
    return jointly


def frozen_master(d88, unknown):
    loc = {}
    venue_loc = {}
    for record in unknown:
        sid = record["native"]
        if sid in CASES:
            loc[record["qualification"]["master_line"]] = sid
            venue_loc[(sid,record["node"])] = record["qualification"]["exchange_line"]
    assert len(loc) == len(CASES) == 6 and len(venue_loc) == 30
    plan = frozen.read(frozen.verify(d88["exact_readset"]))
    master_pin, = [p for p in plan["references"] if Path(p["path"]).name == "security_master_native.csv"]
    roster_index = frozen.read(frozen.verify(plan["D66_index"]))
    venue_pin = roster_index.get("source_locator_pins",{}).get("exchange_intervals_vendor_reconstruction.csv")
    if venue_pin is not None:
        venue_path = frozen.verify(venue_pin)
    else:
        recovery = frozen.D88.parent / "D_资格节点边界与压缩预算修复_v65/real_roster_recovery_v2/index.json"
        pinned = frozen.tracked(recovery)["source_locator_pins"]
        venue_path = frozen.verify(pinned["exchange_intervals_vendor_reconstruction.csv"])
    m = frozen.selected_csv(frozen.verify(master_pin),set(loc),
        ("security_id","ticker","category","cusips","current_company_cik_candidate","firstadded","lastupdated"))
    v = frozen.selected_csv(venue_path,set(venue_loc.values()),
        ("security_id","ticker","start_date","end_date_inclusive","exchange","transition_source"))
    for locator,sid in loc.items():
        assert sid == m[locator]["security_id"] and CASES[sid][1] == m[locator]["current_company_cik_candidate"]
        assert CASES[sid][2] in m[locator]["cusips"].split()
    return ({sid:{"physical_line":i,"source":master_pin["path"],"master":m[i]} for i,sid in loc.items()},
            {key:{"physical_line":i,"source":str(venue_path),"row":v[i]} for key,i in venue_loc.items()})


def public_holding_rows():
    previous_w8, _ = previous("wave8","historical_class_clock.json")
    table = previous_w8["source_table"]
    xml = LANE / "wave8/raw/q3_13f.xml"
    check = frozen.record(xml)
    assert check["sha256"] == table["xml"]["sha256"] and check["bytes"] == table["xml"]["bytes"]
    frozen.INPUTS[str(xml)] = check
    idx = LANE / "wave8/raw/q3_13f_index.htm"
    assert frozen.record(idx)["sha256"] == table["index"]["sha256"]
    frozen.INPUTS[str(idx)] = frozen.record(idx)
    cusips = {v[2]:sid for sid,v in CASES.items()}
    seen = defaultdict(list)
    pos = 0
    for _, el in ElementTree.iterparse(xml,events=("end",)):
        if not el.tag.endswith("}infoTable"):
            continue
        pos += 1
        row = {x.tag.rsplit("}",1)[-1]:x.text for x in el}
        if row["cusip"] in cusips and not row.get("putCall"):
            sid = cusips[row["cusip"]]
            assert (row["nameOfIssuer"],row["titleOfClass"]) == CASES[sid][3:]
            seen[sid].append({"ordinal_one_based":pos,"historical_name":row["nameOfIssuer"],"holder_security_title":row["titleOfClass"],
                              "cusip":row["cusip"],"share_count":el.findtext("{*}shrsOrPrnAmt/{*}sshPrnamt")})
        el.clear()
    assert set(seen) == set(CASES) and pos == table["xml_records_scanned"]
    assert all(x for x in seen.values())
    source_receipt = frozen.tracked(LANE / "wave7/RESULT.json")
    pdf_pin, = [p for p in source_receipt["raw_archive_pins"] if Path(p["path"]).name == "sec_13f_2016q3.pdf"]
    listing = w7.text_for(frozen.verify(pdf_pin))
    assert "Run Date:   10/4/2016" in listing
    corroboration = {}
    for sid,(_,_,cusip,_,_) in CASES.items():
        key = f"{cusip[:6]} {cusip[6:8]} {cusip[8:]}"
        matches = [(i,line.strip()) for i,line in enumerate(listing.splitlines(),1) if line.lstrip().startswith(key)]
        assert len(matches)==1,(sid,matches)
        i,line = matches[0]
        corroboration[sid] = {"line_number":i,"printed_security_entry":line,
                              "SEC_list_run_date":"2016-10-04","source_pin":pdf_pin,
                              "scope":"CUSIP/class descriptive corroboration. Publication minute and earlier node coverage are not asserted."}
    return previous_w8, table, seen, corroboration


def issuer_vintage_index(node_clocks):
    archive = w9.STAGING / "submissions.zip"
    ciks = {v[1] for v in CASES.values()}
    body, command = w9.unzip_bytes(archive,[f"CIK{cik}.json" for cik in sorted(ciks)])
    text = body.decode("utf-8")
    decoder = json.JSONDecoder()
    offset, matches, member_pins = 0, {}, {}
    while offset < len(text):
        fragment = text[offset:]
        offset += len(fragment)-len(fragment.lstrip())
        if offset == len(text):
            break
        start = offset
        company, offset = decoder.raw_decode(text,offset)
        cik = company["cik"]
        assert cik in ciks and cik not in matches
        payload = text[start:offset].encode()
        member_pins[cik] = {"zip_member":f"CIK{cik}.json","object_bytes":len(payload),"object_sha256":sha256(payload).hexdigest()}
        table = company["filings"]["recent"]
        periods = []
        for i,form in enumerate(table["form"]):
            if form!="20-F":
                continue
            row = {k:table[k][i] for k in ("accessionNumber","acceptanceDateTime","filingDate","reportDate","primaryDocument","form")}
            day = datetime.combine(date.fromisoformat(row["filingDate"]),time.max,w7.NY)
            row["conservative_public_bound_utc"] = w7.utc(max(day,datetime.fromisoformat(row["acceptanceDateTime"])))
            periods.append(row)
        matches[cik] = {}
        for node,bound in node_clocks.items():
            allowed = [r for r in periods if datetime.fromisoformat(r["conservative_public_bound_utc"])<=datetime.fromisoformat(bound)]
            best = max(allowed,key=lambda r:datetime.fromisoformat(r["conservative_public_bound_utc"]))
            matches[cik][node] = {**best,"zip_member":f"CIK{cik}.json",
              "filing_body_locator":f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{best['accessionNumber'].replace('-','')}/{best['primaryDocument']}",
              "scope":"Original SEC accession index plus F1 row if present. No warrant/share/depositary classification inferred from this older metadata."}
    assert set(matches)==ciks
    return matches,member_pins,command


def crosscheck_issuer_f1(vintages):
    wanted = {r["accessionNumber"] for nodes in vintages.values() for r in nodes.values()}
    grouping = defaultdict(set)
    for nodes in vintages.values():
        for row in nodes.values():
            day = date.fromisoformat(row["filingDate"])
            grouping[f"{day.year}q{(day.month-1)//3+1}"].add(row["accessionNumber"])
    result, sources = {}, {}
    for quarter,accessions in sorted(grouping.items()):
        path = w9.STAGING / f"F1_SEC_{quarter}.zip"
        with ZipFile(path) as packet:
            meta = packet.getinfo("sub.txt")
            data = packet.read(meta)
        sources[quarter] = {"path":str(path),"member":"sub.txt","bytes":len(data),"sha256":sha256(data).hexdigest(),
                            "member_crc32":f"{meta.CRC:08x}"}
        reader = csv.DictReader(io.TextIOWrapper(io.BytesIO(data),encoding="utf-8"),delimiter="\t")
        for line,row in enumerate(reader,2):
            if row["adsh"] in accessions:
                assert row["adsh"] not in result
                result[row["adsh"]] = {k:row[k] for k in ("cik","name","sic","form","filed","accepted","period")}
                result[row["adsh"]].update({"quarter":quarter,"physical_line":line})
    assert set(result) <= wanted
    for cik,nodes in vintages.items():
        for row in nodes.values():
            f1 = result.get(row["accessionNumber"])
            if f1:
                assert f1["cik"].zfill(10)==cik and f1["form"]=="20-F"
                delta = (datetime.fromisoformat(f1["accepted"]).replace(tzinfo=w7.NY)-datetime.fromisoformat(row["acceptanceDateTime"])).total_seconds()
                assert abs(delta) <= 60
                row["F1_crosscheck"] = {**f1,"f1_versus_submission_index_seconds":delta}
            else:
                row["F1_crosscheck"] = None
    return result,sources


def apply_rank(arithmetic, current_rows, changed_rows):
    merged = current_rows | changed_rows
    numerator, divisor = {}, {}
    for sid,pair in merged.items():
        for side, item in zip((numerator,divisor),pair,strict=True):
            z = item["input"]
            assert item["status"]=="VALID_CARRIER" and z["state"]=="VALID"
            fact = {"value":z["value"],"status":"valid_native_fact",
                    "source_ref":{"parquet_physical_ordinal":z["version_ordinals"],"cache_source_part_index":z["source_parts"]},
                    "filing_date":None,"assumed_available_at":z["selection_clock"],"quality_enum":None,"quality_domain":None}
            side[sid] = ({"cells":{"revenueusd":fact}}, "VALID_CARRIER")
    return arithmetic.rank_cohort(numerator,divisor,merged.keys())


def replay_scenarios(arithmetic, baselines, original, points, prior_class, report):
    num = lambda ranks:sum(WEIGHTS[n]*ranks[n] for n in RANK_NODES)
    seeds = {n:{sid:points[(n,sid)]["pair"] for sid in CASES if points[(n,sid)]["threshold_class"] == AHEAD}
             for n in RANK_NODES}
    before = {}
    for n in RANK_NODES:
        ranks = apply_rank(arithmetic,baselines[n],{})
        assert {sid:r["rank"] for sid,r in ranks.items()}==original[n]
        before[n]=ranks[TARGET]["rank"]
    assert Fraction(num(before),15)==Fraction(report["bounds_at_fixed_target_pair"]["baseline_exact"])

    def evaluate(label, additions, boundary):
        after = {}
        for n in RANK_NODES:
            result = apply_rank(arithmetic,baselines[n],additions[n])
            after[n] = result[TARGET]["rank"]
            assert after[n]-before[n] == len(additions[n])
        direct = arithmetic.weighted_rank([{TARGET:{"rank":after[n]}} for n in RANK_NODES],TARGET,"VALID_CARRIER")
        assert direct==(Fraction(num(after),15),"FINITE",None)
        return {"scenario":label,"basis":boundary,"rank_by_node":after,"weighted_ordinal_rank_exact":str(direct[0]),
                "increment_exact":str(Fraction(num(after)-num(before),15)),
                "rank_admissions":{n:sorted(additions[n]) for n in RANK_NODES}}

    latest = {n:{} for n in RANK_NODES}
    current = "HISTORY:201701"
    for sid in ("SHARADAR:188895","SHARADAR:189623"):
        assert prior_class[sid]["public_only_rule_diagnostic"]=="ELIGIBLE_VENDOR_RECONSTRUCTION"
        latest[current][sid]=seeds[current][sid]
    assert prior_class["SHARADAR:190868"]["public_only_rule_diagnostic"]=="EXCLUDED_NONCOMMON_CATEGORY"
    without_latest_bidu = {n:values.copy() for n,values in seeds.items()}
    del without_latest_bidu[current]["SHARADAR:190868"]
    original_bound = Fraction(report["bounds_at_fixed_target_pair"]["outer_upper_from_qualification_unknown_exact"])
    conditional_interval = [
        str(Fraction(num(before)+2*WEIGHTS[current],15)),
        str(original_bound-Fraction(WEIGHTS[current],15)),
    ]
    return {"frozen_rank_by_node":before,
            "conditionally_adjusted_global_outer_band":conditional_interval,
            "global_outer_band_assumptions":"Keep the frozen current score and unrelated UNKNOWNs. For 201701 only, suppose existing public classification admits SINA and CHKP and excludes Baidu. Earlier nodes are unrestricted. This does not presume strict intake.",
            "scenarios":[
                evaluate("PUBLIC_CLASS_201701_ORDINARY_ONLY",latest,"Prior public class, 201701 only; assumes intake/eligibility for just those two records."),
                evaluate("SIX_RAW_CHECKS_ALL_AHEAD_ADMITTED",seeds,"Arithmetic sensitivity ceiling for these exact keys. Deliberately ignores eligibility for all six."),
                evaluate("SIX_CHECKS_LESS_BIDU_201701",without_latest_bidu,"Remove only the same-node prior public ADS exclusion; earlier eligibility remains unknown."),
            ]}


def build():
    review,_ = previous("wave11","review.json")
    work,work_pin = previous("wave11","impact_worklist.json")
    unknown,_ = previous("wave11","unknown_keys.json")
    missing,pending_pin = previous("wave11","eligible_financial_unknown.json")
    serious = [r for r in missing if not r["nonpositive_exactly_observable_at_frozen_cell"]]
    assert len(missing)==1490 and len(serious)==1324
    preserved = {(r["node"],r["native"]) for r in serious}
    assert len(preserved)==1324
    points = {(r["node"],r["native"]):r for r in unknown if r["native"] in CASES}
    assert len(points)==30 and not (points.keys() & preserved)
    queue = group_keys(work,unknown)
    top = [q["native"] for q in queue if q["exact_predecessor_weight"]==15]
    assert top==list(CASES)[:4]
    d88, arithmetic = arithmetic_sources()
    base, origin, snap, target = ranks_source(d88)
    node_clocks = {n:x["known_at_model"] for n,x in snap.items()}
    master, venues = frozen_master(d88,unknown)
    w8_source, table, holdings, corroboration = public_holding_rows()
    inputs = {r["native"]:r for r in w8_source["cases"].values()}
    vintages,members,unzip_command = issuer_vintage_index(node_clocks)
    f1,f1_sources = crosscheck_issuer_f1(vintages)
    archive_receipt = frozen.tracked(w9.CLOUD / "final_cloud_inventory.json")
    sec_cloud, = [r for r in archive_receipt["files"] if r["title"]=="submissions.zip"]
    received = sec_cloud["created_time"]
    phase = w7.load_module("wave12_phase_actual",frozen.BOARD/"research/real_handoff.py")
    for lookup in (frozen.BOARD/"research/real_handoff.py",frozen.BOARD.parent/"V1.2_P1共用测试包_1.0.0/verify.py",
                   LANE/"wave6/patch_history_node.py",LANE/"wave7/replay_history_201701.py",LANE/"wave8/replay.py",
                   LANE/"wave9/audit_intake.py",LANE/"wave10/replay.py"):
        frozen.INPUTS[str(lookup)] = frozen.record(lookup)
    cases = {}
    holder_clock = w10.verify_public_clock(phase,"SIGNED_DATED_13F_PUBLIC_CLOCK",
        {"observed_at":table["xml"]["observed_at"]},
        {"accessionNumber":table["accession"],"filingDate":table["01"]["filing_date"],"acceptanceDateTime":table["01"]["accepted_at"]},
        node_clocks)
    acc_ids = {table["accession"]:{}}
    for sid,(label,cik,cusip,_,title) in CASES.items():
        example = {}
        for node in RANK_NODES:
            doc = vintages[cik][node]
            acc_ids[doc["accessionNumber"]] = {}
            row = points[(node,sid)]
            market = venues[(sid,node)]
            mp = market["row"]
            day = snap[node]["date_key"]
            assert mp["security_id"]==sid and mp["exchange"]=="NASDAQ"
            assert mp["start_date"]<=day and (mp["end_date_inclusive"] is None or day<=mp["end_date_inclusive"])
            original_clock = w10.verify_public_clock(phase,doc["accessionNumber"],{"observed_at":received},
                doc,{node:node_clocks[node]})
            holder_public = holder_clock["outcomes"][node]["historical_research"]!="EVIDENCE_UNAVAILABLE"
            assert holder_public==(node=="HISTORY:201701")
            if sid in inputs and holder_public:
                public_scope = inputs[sid]["public_only_rule_diagnostic"]
            elif holder_public:
                public_scope = "DATED_13F_HOLDER_CLASS_TITLE_ONLY_ISSUER_BODY_MISSING"
            else:
                public_scope = "ISSUER_FILING_LOCATED_BUT_NO_AT_DATE_CLASS_BODY_IN_READSET"
            example[node] = {"weight":WEIGHTS[node],"public_role_scope":public_scope,
                            "issuer_archival_index":doc,"issuer_index_actual_01":original_clock,
                            "holder_class_observable_at_cutoff":holder_public,
                            "frozen_exchange_interval":market,"qualification_reason":row["qualification_reason"],
                            "financial_pair":row["pair"],"ratio":row["candidate_ratio_exact"],
                            "fixed_threshold":row["rank_threshold_exact"],"rank_impact":row["threshold_class"],
                            "strict_company_intake_at_cutoff":None}
        cases[sid] = {"historical_name":label,"cik":cik,"historical_cusip_2016Q3":cusip,
                      "provider_master":master[sid],"filing_holder_security_title":title,"holder_rows":holdings[sid],
                      "sec_13f_list_corroboration":corroboration[sid],
                      "examples_by_node":example,
                      "maximum_frozen_ordinal_rank_increment_exact":str(Fraction(
                          sum(WEIGHTS[n] for n in RANK_NODES if points[(n,sid)]["threshold_class"]==AHEAD),15)),
                      "next_evidence":"Use dated issuer share-registration or contemporaneous listing-class body for cited accession/CUSIP and an exact version/hash associated with a genuine intake time not later than the node cut-off."}
    scanned = w9.read_clock_files(acc_ids,{sid.split(":")[-1]:{"cusips":[row[2]]} for sid,row in CASES.items()})
    replay = replay_scenarios(arithmetic,base,origin,points,inputs,review)
    return queue, {"status":"PASS_COLLAPSED_WORKLIST_WITH_PUBLIC_EVIDENCE_STRICT_HELD",
        "target":{"native":TARGET,"period":"201801","strict_value":target["raw_value"],"strict_status":target["value_status"],
                  "strict_reason":target["reason"]},
        "scope":{"worklist_pin":work_pin,"worklist_keys":len(work),"native_ids":len(queue),"max_finite_weight_ids":top,
                 "max_finite_weight":15,"eligibility_rows_changed":0,"formal_credit":0,
                 "native_ids_with_multiple_affected_nodes":sum(len(row["nodes"])>=2 for row in queue),
                 "native_ids_covering_both_heaviest_nodes":sum(sum(n["weight"]>=4 for n in row["nodes"])==2 for row in queue),
                 "issuer_lookups":sum(len(r) for r in vintages.values()),"issuer_unique_accessions":len(
                  {r["accessionNumber"] for n in vintages.values() for r in n.values()}),
                 "F1_index_crosschecked_accessions":len(f1),"current_submission_members":len(members)},
        "preserved_non_worklist_financial_gap":{"path":pending_pin["path"],"sha256":pending_pin["sha256"],"all_gap_keys":len(missing),
              "fixed_rank_impact_sensitive_keys":len(preserved),"overlap_with_685":len(
                  preserved & {(r["node"],r["native"]) for r in work})},
        "holder_sec_source":{"accession":table["accession"],"issuer_index_clock":holder_clock,"xml":table["xml"]},
        "submissions_read":unzip_command,"sec_submissions_member_pins":members,
        "quarterly_metadata_pins":f1_sources,"scoped_intake_search":scanned,"cases":cases,"rank_replay":replay,
        "original_outer_band_fixed_target_conditional_base":{
            "baseline_exact":review["bounds_at_fixed_target_pair"]["baseline_exact"],
            "max_from_qualification_unknown_exact":review["bounds_at_fixed_target_pair"]["outer_upper_from_qualification_unknown_exact"]},
        "frozen_inputs":list(frozen.INPUTS.values())
    }


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--verify",action="store_true")
    args=parser.parse_args()
    queue,report=build()
    for name,data in (("grouped_worklist.json",queue),("cross_node_replay.json",report)):
        path=HERE/name
        if args.verify:
            assert frozen.read(path)==data,name
        else:
            frozen.save(path,data)
    print(f"PASS grouped 685 keys into {len(queue)} securities; 30 exact case/cutoff rows, "
          f"{report['scope']['F1_index_crosschecked_accessions']} original index cross-checks, "
          "1324 eligible financial gaps preserved; strict HELD")
