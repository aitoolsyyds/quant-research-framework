"""Record public source findings and probe the free NYSE file index."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


HERE = Path(__file__).resolve().parent
REDDIT = "https://www.reddit.com/r/Vitards/comments/1h8eb7t/earnings_and_economic_calendars_week_of_129/"
SOURCES = {
    "reddit_metadata": REDDIT + ".json?raw_json=1",
    "nyse_daily_taq_samples": "https://ftp.nyse.com/Historical%20Data%20Samples/DAILY%20TAQ/",
    "zacks_syndicated_recap": "https://talkmarkets.com/article/macy-s-lags-q3-earnings-estimates?post=473393",
    "sec_index": "https://www.sec.gov/Archives/edgar/data/794367/000162828024050691/0001628280-24-050691-index.htm",
}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def probe(item):
    key, url = item
    try:
        response = urlopen(url, timeout=12)
    except HTTPError as error:
        response = error
    except URLError as error:
        return key, {"url":url, "observed_at":now(), "http_status":None, "error":str(error.reason)}
    with response:
        raw = response.read(1_000_001)
        if len(raw) > 1_000_000:
            raise ValueError("Public index or page exceeded download bound")
        info = {"url":url, "resolved_url":response.geturl(), "observed_at":now(),
                "http_status":response.status, "bytes":len(raw), "sha256":sha256(raw).hexdigest(),
                "content_type":response.headers.get("Content-Type"), "local_file":None}
        if key == "nyse_daily_taq_samples" and response.status == 200:
            filename = "nyse_taq_public_index.html"
            with (HERE/filename).open("xb") as saved:
                saved.write(raw)
            dated = sorted(set(re.findall(rb"_(20[0-9]{6})\.gz", raw)))
            info.update(local_file=filename, sample_file_dates=[d.decode() for d in dated],
                        filename_matches_target_date=b"20241211" in dated)
        return key, info


def main():
    if (HERE/"public_evidence.json").exists():
        raise SystemExit("Public findings already frozen")
    with ThreadPoolExecutor(max_workers=4) as pool:
        probes = dict(pool.map(probe, SOURCES.items()))
    # Public text and metadata were separately read on the linked pages.
    findings = {
        "captured_at":now(),
        "instrument_id":"SEC-CIK:0000794367:COMMON",
        "quarter_end":"2024-11-02",
        "public_direct_probes":probes,
        "reddit_calendar":{
            "permalink":REDDIT+"m0y654o/",
            "public_json_url":SOURCES["reddit_metadata"],
            "comment_id":"m0y654o",
            "parent_id":"t3_1h8eb7t",
            "created_utc_epoch":1733614274,
            "edited":False,
            "consensus_eps_as_labeled_usd":"0.07",
            "whisper_number_usd":"0.05",
            "described_issuer_publication_et":"2024-12-11 06:55",
            "evidence_class":"timestamped_public_repost_not_vendor_vintage",
            "vendor_original_publication_time":None,
            "vendor_original_version":None,
            "reported_eps_methodology":None,
        },
        "zacks_pre_event_direction":{
            "url":"https://www.zacks.com/stock/news/2381730/will-macys-m-beat-estimates-again-in-its-next-earnings-report?art_rec=blog-tale_of_the_tape-up_next-ID01-txt-2381730",
            "publisher_display_date":"2024-12-10",
            "conservative_public_by_utc":"2024-12-11T05:00:00Z",
            "earnings_esp_pct":"61.62",
            "dollar_estimate_for_target_quarter":None,
        },
        "zacks_syndicated_post_event":{
            "url":SOURCES["zacks_syndicated_recap"], "displayed_publication":"2024-12-11 09:40 EST",
            "conservative_public_by_utc":"2024-12-11T14:41:00Z",
            "zacks_reported_consensus_eps_usd":"0.07",
            "reported_adjusted_eps_usd":"0.04",
            "vendor_snapshot_clock":None,
        },
        "sec_item_8_01":{
            "index":SOURCES["sec_index"],
            "filing":"https://www.sec.gov/Archives/edgar/data/794367/000162828024050691/n-20241211.htm",
            "accession":"0001628280-24-050691",
            "accepted_at_utc":"2024-12-11T11:58:21Z",
            "internal_committee_decision_date":"2024-12-10",
            "fact":"The committee determined that the previously filed management assessment of internal controls should no longer be relied on. The auditor's opinion on effectiveness was also affected.",
            "exact_public_dispatch_utc":None,
        },
    }
    with (HERE/"public_evidence.json").open("x") as output:
        json.dump(findings, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print("FROZEN", findings["captured_at"], {key:value["http_status"] for key,value in probes.items()})


if __name__ == "__main__":
    main()
