"""Reopen Wave 33 results and independently exercise decisive evidence boundaries."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path
import re
import subprocess


HERE = Path(__file__).resolve().parent


def read(name):
    return json.loads((HERE/name).read_bytes())


def pdf_text(name):
    return subprocess.run(["pdftotext","-q","-layout",str(HERE/"public"/name),"-"],
                          capture_output=True,text=True,check=True).stdout


def verify(primary, repeat):
    result, second = read(primary), read(repeat)
    assert (HERE/primary).read_bytes() == (HERE/repeat).read_bytes()
    cases = result["cases"]
    assert len(cases)==20 and len({x["security_id"] for x in cases})==20
    assert [int(x["security_id"].split(":")[1]) for x in cases] == [
        114421,114482,115144,115435,115438,115749,119246,119247,120315,120388,
        120803,121545,121546,121722,122333,122718,123131,123140,123145,123151,
    ]
    assert result["next_untaken"]=="SHARADAR:123163"
    assert set(result["queue_exclusions"]).isdisjoint({int(x["security_id"].split(":")[1]) for x in cases})
    assert Counter(x["identity"]["classification"] for x in cases)=={
        "CANDIDATE_NASDAQ_ORDINARY":6,"CANDIDATE_NASDAQ_ADS_OR_ADR":11,
        "CANDIDATE_OFF_NASDAQ_ADR":2,"UNRESOLVED_EXACT_HISTORICAL_SECURITY":1,
    }
    assert all(x["frozen_state"]=="UNKNOWN" and len(x["links"])==16 for x in cases)
    assert len({(x["date"],x["c136_column"]) for item in cases for x in item["links"]})==320
    assert all(x["identity"]["historical_project_received_at"] is None
               and x["identity"]["market_first_available_at"] is None
               and x["identity"]["frozen_qualification_change"] is None for x in cases)
    expected_old={"AKZOY":"010199305","REXMY":"761655604","EMITF":"M37605116","XTLB":"98386D208",
                  "GENE":"37185R208","PRAN":"739727204","WPPGY":"92937A102","EVAR":"G55598109"}
    known={x["identity"]["historical_symbol"]:x["identity"] for x in cases}
    assert all(known[symbol]["cusip"]["candidate"]==cusip for symbol,cusip in expected_old.items())
    assert known[None]["cusip"]["candidate"] is None and known[None]["historical_venue"] is None
    postnl=pdf_text("postnl_2015_report.pdf")
    assert "The OTC code is PNLYY" in postnl and "PSTNY" not in postnl
    akzo=pdf_text("akzonobel_2015_report.pdf")
    assert all(t in akzo for t in ("AKZOY","OTCQX","US0101993055"))
    rexm=pdf_text("ball_2015_rexam_proxy.pdf")
    assert re.search(r"Rexam American Depositary Receipts under the symbol REXMY on\s+the over the counter market",rexm)
    cresud=pdf_text("cresud_2015_report.pdf")
    assert "CRESY" in cresud and re.search(r"Since March 1997, our ADRs",cresud,re.I)
    for name,old_or_new in (("emitf_2016_action.html","M37605124"),
                            ("xtlb_2017_action.html","98386D307"),("gene_2019_action.html","37185R307"),
                            ("osn_2016_action.html","688410208")):
        assert old_or_new in (HERE/"public"/name).read_text()
    late=known["EMITF"]["sources"][1]
    assert late["sec_metadata"]["sec_accepted_at"]=="2016-04-21T19:00:35.000Z"
    assert late["eligible_cuts_by_sec_acceptance_only"]==[
        "2016-04-21","2016-04-22","2016-04-25","2016-04-26","2016-04-27"]
    assert all(not item["eligible_cuts_by_sec_acceptance_only"]
               for row in known.values() for item in row["sources"]
               if item.get("timing_vs_original")=="after_last_cut_continuity_only")
    for name, expected in result["public_file_pins"].items():
        with (HERE/"public"/name).open("rb") as stream:
            assert file_digest(stream,"sha256").hexdigest()==expected["sha256"]
    assert result["same_time_formal_qualification_transitions"]==0
    return {"verified_at":datetime.now(timezone.utc).isoformat(),"byte_identical_independent_run":result==second,
            "verified_original_unknown_seat_days":320,"public_pdf_html_checks":8,"frozen_qualification_changes":0,
            "verified_current_public_file_hashes":len(result["public_file_pins"]),
            "historical_intake_confirmed":0,"newest_within_window_example":"EMITF 5/16 acceptance-only cuts"}


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--primary", required=True)
    p.add_argument("--repeat", required=True)
    p.add_argument("--output", required=True)
    args=p.parse_args()
    for name in (args.primary,args.repeat,args.output):
        assert Path(name).name == name and name.endswith(".json")
    out=HERE/args.output
    assert not out.exists()
    out.write_text(json.dumps(verify(args.primary,args.repeat),indent=2,ensure_ascii=False)+"\n")
    print("20 IDs, 320 frozen UNKNOWN seats, source SHA and decisive document text re-opened.")
