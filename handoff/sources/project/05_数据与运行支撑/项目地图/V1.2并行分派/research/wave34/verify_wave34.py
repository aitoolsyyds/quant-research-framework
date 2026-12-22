"""Independently read the body files, original receipt boundaries and counterexamples."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import subprocess

from review_wave34 import HERE, screen_observation


EXPECTED = [
    ("123163","NYMX","P73398102"),("123165","RDCM","M81865111"),("123166","AMCN","009411109"),
    ("123683","CLLS","15117K103"),("123688","SPI","78470H109"),("123707","HCM","44842L103"),
    ("123708","OASM","67421W109"),("123721","RCON","G7415M108"),("124125","CCCL","G2113X100"),
    ("124193","CCRC","G2118P102"),("124276","MESO","590717104"),("124278","CXRX","206519100"),
    ("124311","KBSF","Y46002104"),("124549","PAAC","G68588105"),("124614","VOD","92857W308"),
    ("124629","DRWI","26144M400"),("124650","NVCN","64065J106"),("124725","HLG","40522L108"),
    ("155756","GSM","G33856108"),("155760","AAAP","00790T100"),
]


def body(path):
    if path.suffix==".pdf":
        return subprocess.run(["pdftotext","-q","-layout",str(path),"-"],capture_output=True,check=True,text=True).stdout
    return path.read_text()


def sha(path):
    with path.open("rb") as f:
        return file_digest(f,"sha256").hexdigest()


def verify(p1,p2):
    assert p1.read_bytes()==p2.read_bytes()
    report=json.loads(p1.read_bytes())
    assert report["first_rank"]==21 and report["last_rank"]==40 and report["next_unselected_security_id"]=="SHARADAR:156239"
    cases=report["cases"]
    assert [(c["security_id"].removeprefix("SHARADAR:"),c["identity"]["historical_symbol"],c["identity"]["cusip"]["candidate"])
            for c in cases]==EXPECTED
    assert len({(r["date"],r["c136_column"]) for c in cases for r in c["links"]})==320
    assert report["seat_days"]==320 and report["research_finding_counts"]=={
        "CANDIDATE_NASDAQ_ORDINARY":11,"CANDIDATE_NASDAQ_ADS_OR_ADR":9}
    assert all(len(c["links"])==16 and c["frozen_state"]=="UNKNOWN" and c["identity"]["formal_qualification_change"] is None
               and c["identity"]["historical_project_received_at"] is None for c in cases)
    assert all(r["receipt_check"]=="RESEARCH_CANDIDATE_ONLY_HISTORICAL_INTAKE_UNPROVEN"
               for c in cases for r in c["links"])
    by_symbol={c["identity"]["historical_symbol"]:c for c in cases}
    assert by_symbol["PAAC"]["vendor_life_reconstruction"]["common_unit_separation_dates"]=="2015-11-12"
    assert any((r["from_value"],r["to_value"],r["date"])==("PAACU","PAAC","2015-11-12")
               for r in by_symbol["PAAC"]["vendor_ticker_changes"])
    assert {s["date"] for s in by_symbol["PAAC"]["links"]}=={s["date"] for s in by_symbol["GSM"]["links"]}
    ccc=next(row for row in by_symbol["CCCL"]["identity"]["sources"] if row.get("clock_status")=="straddles_cuts")
    assert ccc["sec_metadata"]["sec_accepted_at"]=="2016-04-20T20:55:12.000Z"
    assert ccc["days_after_acceptance_only"]==["2016-04-21","2016-04-22","2016-04-25","2016-04-26","2016-04-27"]
    assert all(not r["days_after_acceptance_only"] for c in cases for r in c["identity"]["sources"]
               if r.get("clock_status")=="after_all_cuts")
    probes={
        "cross_permanent_id":("GSM",{"security_id":"SHARADAR:155760"},"WRONG_PERMANENT_SECURITY"),
        "gsm_predecessor":("GSM",{"cusip":"37954N206"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "paacu_units":("PAAC",{"symbol":"PAACU","cusip":"G68588139"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "paac_warrants":("PAAC",{"symbol":"PAACW","asset_class":"WARRANT"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "kbsf_otc_warrant":("KBSF",{"symbol":"KBSFW","listing":"OTC"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "vod_nyse_note":("VOD",{"listing":"NYSE","asset_class":"FLOATING_RATE_NOTE"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "hcm_london_same_symbol":("HCM",{"listing":"AIM","asset_class":"ORDINARY"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "oasm_stockholm_same_symbol":("OASM",{"listing":"NASDAQ_STOCKHOLM","asset_class":"ORDINARY"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "spi_underlying_ordinary":("SPI",{"cusip":"G8651P102","asset_class":"ORDINARY"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "amcn_later_cusip":("AMCN",{"cusip":"009411208"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "cccl_later_cusip":("CCCL",{"cusip":"G2113X134"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "ccrc_clearing_not_venue":("CCRC",{"listing":"OTC"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "cxrx_toronto_successor":("CXRX",{"cusip":"20653P102","listing":"TSX"},"WRONG_LISTING_FOR_TRADED_CLASS"),
        "dragon_old_class":("DRWI",{"cusip":"26144M103"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "dragon_warrant":("DRWI",{"symbol":"DRWIW","cusip":"26144M129"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "meso_later_depositary":("MESO",{"cusip":"590717401"},"WRONG_TRADED_CLASS_OR_IDENTIFIER"),
        "before_first_seat":("NYMX",{"cutoff":(datetime.fromisoformat(cases[0]["links"][0]["qualification_clock"])
                              -timedelta(microseconds=1)).isoformat()},"OUTSIDE_LOCKED_CUTS"),
        "after_last_seat":("NYMX",{"cutoff":(datetime.fromisoformat(cases[0]["links"][-1]["qualification_clock"])
                             +timedelta(microseconds=1)).isoformat()},"OUTSIDE_LOCKED_CUTS"),
    }
    tested={}
    for name,(symbol,change,expected) in probes.items():
        case=by_symbol[symbol]
        idn=case["identity"]
        source={"security_id":case["security_id"],"symbol":symbol,"cusip":idn["cusip"]["candidate"],
                "listing":idn["historical_venue"],"asset_class":idn["finding"],"cutoff":case["links"][0]["qualification_clock"]}
        tested[name]=screen_observation(case,**(source | change))
        assert tested[name]==expected,name
    raw_expect={
        "public/cdcc_concordia_change.pdf":("Toronto Stock Exchange","June 30, 2016","20653P 10 2"),
        "public/nasdaq_vod_2014_action.html":("92857W308","February 24, 2014"),
        "public/bny_oasm_notice.pdf":("Oasmia","67421W109"),
        "public/sse_hlg_2015_report.pdf":("HLG","存托凭证"),
        "public/miax_airmedia_2019.pdf":("009411208","APRIL 10, 2019"),
        "public/nasdaq_vod_2009_launch.html":("October 29, 2009","American Depository Receipts"),
        "public/nasdaq_recon_2019_action.html":("December 27, 2019","G7415M124"),
    }
    assert set(raw_expect)==set(report["public_body_pins"])
    for name,words in raw_expect.items():
        path=HERE/name
        assert sha(path)==report["public_body_pins"][name]["sha256"]
        contents=body(path)
        assert all(w in contents for w in words),name
    return {"verified_at":datetime.now(timezone.utc).isoformat(),"byte_identical_readback":True,
            "320_receipt_checks_research_only":True,"positive_seats":320,"negative_rejections":tested,
            "verified_original_public_bodies":len(raw_expect),"historical_project_receipts":0,
            "formal_eligibility_changes":0,
            "classified":dict(Counter(c["identity"]["finding"] for c in cases))}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for arg in ("primary","repeat","output"):
        p.add_argument("--"+arg,required=True)
    a=p.parse_args()
    names=[(HERE/v).resolve() for v in (a.primary,a.repeat,a.output)]
    assert all(x.parent==HERE and x.suffix==".json" for x in names) and not names[2].exists()
    result=verify(*names[:2])
    names[2].write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(f"Reopened 20 IDs, 320 research-only receipts and {len(result['negative_rejections'])} controlled refusals.")
