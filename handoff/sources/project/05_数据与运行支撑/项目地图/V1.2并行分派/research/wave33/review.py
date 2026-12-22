"""Verify twenty frozen Cross26 seats and attach only time-bounded identity observations."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile

import numpy as np


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PREVIOUS = HERE.parents[1]/"selection/wave29"
PUBLIC = HERE/"public"
REASON = "UNKNOWN_FOREIGN_CERTIFICATE_TYPE"
ANCHORS = {
    "reconciliation.json":"703af8eecd1af5b95228036ee13c562423916c75324457b444584860cf37a51e",
    "public_evidence.json":"0b8c3673940b79d31b6835f2b9e7deaaf38073b555764f1267ed9a8201d0f4a3",
    "unknown_by_security.csv":"f9fb2773e9ccc841e794add41c8c47b73bf959d6b546b64eae58280786924a19",
    "unknown_seat_days.csv":"1f80e2c6d54425dfbfbd95ac90d62ee1f889fda1b2d23cb6af602c7b77466de2",
}
LOCATORS = {
    "master_line":"security_master_native.csv",
    "life_line":"listing_life_boundaries.csv",
    "exchange_line":"exchange_intervals_vendor_reconstruction.csv",
    "sic_line":"sic_intervals_vendor_reconstruction.csv",
}
PUBLIC_SOURCES = {
    "ball_2015_rexam_proxy.pdf":"https://investors.ball.com/sec-filings/all-sec-filings/content/0001047469-15-005699/0001047469-15-005699.pdf",
    "osn_2016_action.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2016-195",
    "nasdaq_2016_symbols.pdf":"https://www.nasdaqtrader.com/content/newsalerts/2016/eta/OpeningCrossProtectionSymbolGroups.pdf",
    "cresud_2015_report.pdf":"https://www.cresud.com.ar/uploads/files/CRESUD-ANNUAL_REPORT_2015-FINAL.pdf",
    "emitf_2016_action.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2016-139",
    "xtlb_2017_action.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2017-26",
    "gene_2019_action.html":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2019-160",
    "postnl_2015_report.pdf":"https://annualreport.postnl.nl/app/uploads/2026/01/PostNL-Annual-Report-2015.pdf",
    "akzonobel_2015_report.pdf":"https://www.akzonobel.com/content/dam/akzonobel-corporate/global/en/investor-relations-images/result-center/archive-annual-reports/2019-2010/Akzonobel-annual-report-2015.pdf",
}


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream,"sha256").hexdigest()


def rows(path):
    with path.open(newline="",encoding="utf-8-sig") as stream:
        reader = csv.DictReader(stream)
        line = 2
        result = {}
        for row in reader:
            result[line] = row
            line = reader.line_num+1
        return result


def native(key):
    return int(key.removeprefix("SHARADAR:"))


def verified_input_paths():
    for name, expected in ANCHORS.items():
        assert sha(PREVIOUS/name)==expected, name
    inputs = read(PREVIOUS/"reconciliation.json")["inputs"]
    names = ("c136_array","c136_index","reference_mask",*LOCATORS.values())
    resolved = {}
    for key in names:
        ref = inputs[key]
        path = PROJECT/ref["path"]
        assert sha(path)==ref["sha256"], key
        resolved[key] = path
    return resolved,PROJECT/inputs["sec_archive_members_only"]["path"]


def build_queue(paths):
    observed = read(PREVIOUS/"public_evidence.json")
    excluded = {item["native"] for item in observed["cases"]} | set(map(int,observed["held_negative"]))
    seats = defaultdict(list)
    for line,s in rows(PREVIOUS/"unknown_seat_days.csv").items():
        seats[s["security_id"]].append((line,s))
    candidates = []
    for line,item in rows(PREVIOUS/"unknown_by_security.csv").items():
        key = item["security_id"]
        linked = seats[key]
        if item["c136_reason"] == REASON and native(key) not in excluded and not item["research_candidate_dates"] and {
                row["vendor_venue"] for _,row in linked} == {"NASDAQ"}:
            assert item["candidate_state"]=="PENDING_EVIDENCE"
            assert all(row["candidate"]=="PENDING_EVIDENCE" and row["c136_reason"]==REASON for _,row in linked)
            assert item["unknown_dates"].split()==[row["date"] for _,row in linked]
            assert len(linked)==int(item["seat_days"])
            candidates.append((line,item))
    candidates.sort(key=lambda row:(-int(row[1]["seat_days"]),native(row[1]["security_id"])))
    cutoff = candidates[20][1]
    tables = {key:rows(paths[name]) for key,name in LOCATORS.items()}
    with np.load(paths["c136_array"],allow_pickle=False) as file:
        c136 = {key:file[key] for key in ("native","date","state","reason",*LOCATORS)}
    with np.load(paths["reference_mask"],allow_pickle=False) as file:
        reference = {key:file[key] for key in ("native","dates","state")}
    index = read(paths["c136_index"])
    reason_codes = index["reason_codes_by_decision_date"]
    assert np.array_equal(c136["native"],reference["native"]) and len(c136["native"])==21052
    ref_dates = {day:i for i,day in enumerate(reference["dates"])}
    queue = []
    for rank,(line,item) in enumerate(candidates[:20],1):
        key = item["security_id"]
        links = []
        for seat_line,s in seats[key]:
            i,j = int(s["c136_row"]),int(s["c136_column"])
            day = s["date"]
            assert int(c136["native"][j])==native(key) and c136["date"][i]==day
            assert c136["state"][i,j]==reference["state"][ref_dates[day],j]==2
            reason_code = int(s["c136_reason_code"])
            assert int(c136["reason"][i,j])==reason_code==int(reason_codes[day][REASON])
            assert datetime.fromisoformat(s["qualification_clock"]).isoformat()==f"{day}T20:00:00+00:00"
            pointers = {}
            for name in LOCATORS:
                pointer = int(s[name])
                assert pointer==int(c136[name][j] if name=="master_line" else c136[name][i,j])
                ptr = tables[name].get(pointer)
                if ptr is not None:
                    assert native(ptr.get("security_id") or ptr["permaticker"])==native(key)
                pointers[name] = pointer
            exchange = tables["exchange_line"][pointers["exchange_line"]]
            assert exchange["start_date"]<=day<=(exchange["end_date_inclusive"] or "9999-12-31") and exchange["exchange"]=="NASDAQ"
            links.append({"date":day,"qualification_clock":s["qualification_clock"],"wave29_seat_csv_line":seat_line,
                          "c136_row":i,"c136_column":j,"cross26_reference_row":ref_dates[day],
                          "reason_code":reason_code,**pointers})
        master = tables["master_line"][links[0]["master_line"]]
        assert master["ticker"]==item["snapshot_ticker"] and master["category"]==item["snapshot_category"]
        life = tables["life_line"][links[0]["life_line"]]
        queue.append({"rank":rank,"security_id":key,"frozen_ticker":item["snapshot_ticker"],"frozen_reason":REASON,
                      "frozen_state":"UNKNOWN","seat_days":len(links),"wave29_summary_csv_line":line,
                      "vendor_cusip_candidates":master["cusips"].split(),"current_cik_locator_only":master["current_company_cik_candidate"],
                      "vendor_exchange_boundary":exchange["left_boundary_basis"],
                      "vendor_listed_dates":life["listed_dates"],"links":links})
    return {"queue":queue,"excluded_previous_ids":sorted(excluded),"next_untaken":cutoff["security_id"],
            "nasdaq_screen":"same original NASDAQ reconstruction label for every unknown seat; identity and venue subject to review"}


def sec_entry(archive, cik, accession):
    member = f"CIK{int(cik):010d}.json"
    content = archive.read(member)
    issuer = json.loads(content)
    assert int(issuer["cik"])==int(cik)
    year = "20"+accession.split("-")[1]
    shards = [r["name"] for r in issuer["filings"]["files"] if r["filingFrom"][:4]<=year<=r["filingTo"][:4]]
    primary = (member,content,issuer["filings"]["recent"])
    sequence = [primary]
    for shard in shards:
        try:
            payload = archive.read(shard)
        except KeyError:
            continue
        sequence.append((shard,payload,json.loads(payload)))
    for name,raw,sec in sequence:
        ix = [i for i,x in enumerate(sec["accessionNumber"]) if x==accession]
        assert len(ix)<=1,(cik,accession)
        if ix:
            i, = ix
            return {"cik":int(cik),"accession":accession,"form":sec["form"][i],"filing_date":sec["filingDate"][i],
                    "sec_accepted_at":sec["acceptanceDateTime"][i],"primary_document":sec["primaryDocument"][i],
                    "sec_member":name,"sec_member_sha256":sha256(raw).hexdigest(),"sec_member_bytes":len(raw),
                    "content_type":"local SEC submissions metadata; hash does not represent the public filing body"}
    return {"cik":int(cik),"accession":accession,"sec_accepted_at":None,"sec_member":member,
            "sec_member_sha256":sha256(content).hexdigest(),
            "content_type":"accession not found in readable local submissions tables"}


def cusip_valid(code):
    table = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ*@#"
    if len(code)!=9 or any(c not in table for c in code) or not code[-1].isdigit():
        return False
    weighted = [table.index(c)*(1+(i%2)) for i,c in enumerate(code[:8])]
    return (sum(n//10+n%10 for n in weighted)+int(code[-1]))%10==0


def attach(queue, archive_path):
    factfile = HERE/"public_evidence.json"
    evidence = read(factfile)
    metadata = {}
    for filing in sorted(PUBLIC.iterdir()):
        assert filing.name in PUBLIC_SOURCES
        metadata[filing.name] = {"url":PUBLIC_SOURCES[filing.name],"sha256":sha(filing),"bytes":filing.stat().st_size}
    pdf = subprocess.run(["pdftotext","-layout",str(PUBLIC/"nasdaq_2016_symbols.pdf"),"-"],
                         capture_output=True,text=True,check=True).stdout
    symbols = defaultdict(list)
    for number,line in enumerate(pdf.splitlines(),1):
        match = re.fullmatch(r"\s*(\d+/\d+/2016)\s+Tranche\s+(\d+)\s+([A-Z]+)\s*",line)
        if match:
            date,tranche,ticker = match.groups()
            symbols[ticker].append({"text_line":number,"schedule_effective":date,"tranche":int(tranche)})
    cases = queue["queue"]
    assert set(evidence["cases"])=={item["security_id"] for item in cases}
    verified_at = datetime.fromisoformat(evidence["analyst_sealed_at"])
    assert verified_at<=datetime.now(timezone.utc)
    with ZipFile(archive_path) as sec:
        for item in cases:
            fact = evidence["cases"][item["security_id"]]
            first_cut = datetime.fromisoformat(item["links"][0]["qualification_clock"])
            last_cut = datetime.fromisoformat(item["links"][-1]["qualification_clock"])
            material = []
            for link in fact["sources"]:
                entry = dict(link)
                if "accession" in link:
                    sec_pin = sec_entry(sec,link.get("cik",item["current_cik_locator_only"]),link["accession"])
                    entry["sec_metadata"] = sec_pin
                    stamp = sec_pin["sec_accepted_at"]
                    if stamp:
                        accepted = datetime.fromisoformat(stamp)
                        entry["timing_vs_original"] = ("before_first_cut" if accepted<=first_cut else
                            "within_window_check_each_seat" if accepted<=last_cut else "after_last_cut_continuity_only")
                        entry["eligible_cuts_by_sec_acceptance_only"] = [
                            s["date"] for s in item["links"] if accepted<=datetime.fromisoformat(s["qualification_clock"])]
                    else:
                        entry["timing_vs_original"] = "sec_acceptance_unverified"
                        entry["eligible_cuts_by_sec_acceptance_only"] = []
                if entry.get("local_public_file"):
                    entry["sealed_public_file"] = metadata[entry["local_public_file"]]
                entry["original_web_document_sha256"] = (entry["sealed_public_file"]["sha256"]
                    if entry.get("sealed_public_file") and entry["url"].split("#")[0]==entry["sealed_public_file"]["url"]
                    else None)
                material.append(entry)
            bound = fact["cusip"]["candidate"]
            if bound is not None:
                assert cusip_valid(bound) and bound in item["vendor_cusip_candidates"], (item["security_id"], bound)
            item["identity"] = {**fact,"sources":material,"historical_project_received_at":None,
                                "market_first_available_at":None,"frozen_qualification_change":None,
                                "nasdaq_march_operational_symbol_rows":symbols.get(fact["historical_symbol"],[])}
    return {"cases":cases,"research_status_counts":dict(Counter(x["identity"]["classification"] for x in cases)),
            "seat_days":sum(x["seat_days"] for x in cases),"public_file_pins":metadata,
            "original_frozen_status":"UNKNOWN","original_historical_project_intake":None,
            "source_manifest_sha256":sha(factfile),"public_review_notes_sealed_at":evidence["analyst_sealed_at"],
            "same_time_formal_qualification_transitions":0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-only",action="store_true")
    parser.add_argument("--output",required=True)
    args = parser.parse_args()
    target = (HERE/args.output).resolve()
    assert target.parent==HERE and not target.exists(), "use a fresh output filename in Wave 33"
    paths, sec = verified_input_paths()
    queue = build_queue(paths)
    blob = queue if args.queue_only else attach(queue,sec) | {
        "queue_exclusions":queue["excluded_previous_ids"],"next_untaken":queue["next_untaken"],
        "nasdaq_screen":queue["nasdaq_screen"],"original_input_sha256":
        {str(path.relative_to(PROJECT)):sha(path) for path in paths.values()},
        "previous_input_sha256":ANCHORS,"local_sec_archive_path":str(sec.relative_to(PROJECT)),
    }
    target.write_text(json.dumps(blob,ensure_ascii=False,indent=2)+"\n")
    print(f"Bound 20 securities and {sum(x['seat_days'] for x in queue['queue'])} frozen seat-days.")


if __name__ == "__main__":
    main()
